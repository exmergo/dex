"""Semantic-layer authoring: dbt semantic models / MetricFlow YAML as plan edits.

``define`` and ``update`` are plan producers into the same store as model SQL;
``transform apply`` writes them into the project. The engine validates the YAML
the agent authored; MetricFlow's own schemas are the validator of record, with a
structural fallback when they are absent so validation degrades to a warning,
never to silence. MetricFlow ships those schemas as
``metricflow_semantic_interfaces``; the older ``dbt-semantic-interfaces`` package
is the same schemas under the name dbt used before the split, and is still what
older pins carry. Both are tried, newest first.

A payload arrives in one of two units. A **whole file** is the original: the
caller sends the complete new content for a path. A **definition** names one
semantic model or metric and nothing else; :func:`splice_definitions` resolves a
set of those into whole-file content, so everything downstream (the plan store,
the diffs, the conflict hashing, ``transform apply``) sees the unit it always
has. The definition unit exists because the whole-file one forces a caller
adding two metrics to restate the twenty-seven it is not touching, which buries
the real change in the review and puts twenty-seven hand-copied definitions at
risk of a typo that only ``dbt parse`` would catch.

dbt has two spellings of the layer, and the unit writes both. The older one
lists definitions in top-level blocks. The latest one (dbt 1.12) nests them in
their model's own entry, which :mod:`.nested_semantics` edits: an entry names
that model beside its content, and the content is placed as it was sent. Neither
is translated into the other, since a measure has no counterpart in the latest
spec but a public metric nobody named.

A definition can also be *removed*: an entry carrying ``"op": "delete"`` names
one and takes it out of the file that declares it. Removal is always declared
and never inferred from an omission, because the unit's whole promise is that a
definition it does not mention is left alone, and a payload that deleted by
omission would turn that promise inside out.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any, NamedTuple

import yaml

from ..dbt_project import (
    _ALLOWED_ROOT_FILES,
    DbtProjectView,
    EditOp,
    SourceFile,
    content_hash,
    document_semantic_entries,
    latest_spec_entries,
    metric_inputs,
    model_file,
    yaml_documents,
)
from ..errors import RequestError
from ..metric_annotations import annotation_problems
from ..yaml_spans import uses_anchors_or_aliases
from .declarations import _python_models
from .nested_semantics import (
    check_semantic_model,
    drop_metric,
    ensure_entry,
    ignored_keys,
    put_metric,
    refuse_ignored_metrics,
    set_semantic_model,
    ungrained_time_dimensions,
)
from .validate import EditValidationError


def _metricflow_validators() -> tuple[Any, Any] | None:
    """The MetricFlow schema validators, or None where they are not installed.

    MetricFlow ships its schemas as ``metricflow_semantic_interfaces``; the
    older ``dbt-semantic-interfaces`` package is the same schemas under the name
    dbt used before the split, and is still what an older pin carries. Both are
    tried, newest first, because the package name alone used to decide whether
    the validator ran at all: a pin that shipped the other name imported
    nothing, the ``ImportError`` was caught, and the YAML was checked
    structurally with a warning that read like routine news.

    Returns None rather than raising, so the caller can degrade to the
    structural check and say which package is missing.
    """
    try:
        from metricflow_semantic_interfaces.parsing.schemas import (
            metric_validator,
            semantic_model_validator,
        )
    except ImportError:
        try:
            from dbt_semantic_interfaces.parsing.schemas import (
                metric_validator,
                semantic_model_validator,
            )
        except ImportError:
            return None
    return metric_validator, semantic_model_validator


# The metric keys dbt's latest YAML spec lifted out of `type_params`.
_LATEST_METRIC_KEYS = frozenset(
    {
        "agg",
        "expr",
        "numerator",
        "denominator",
        "input_metric",
        "input_metrics",
        "base_metric",
        "conversion_metric",
    }
)


def _is_latest_metric(entry: Any) -> bool:
    """Whether a metric entry is written in dbt's latest YAML spec.

    dbt reads a metric with no ``type_params`` as the latest spec. An entry that
    carries none of that spec's own keys either is an older one missing its
    ``type_params``, and stays with the checks that say so.
    """

    return (
        isinstance(entry, dict)
        and "type_params" not in entry
        and not _LATEST_METRIC_KEYS.isdisjoint(entry)
    )


class _LatestMetrics(NamedTuple):
    """One document's metrics in dbt's latest YAML spec, by where they sit."""

    nested: list[dict[str, Any]]  # under a model in `models:`
    top_level: list[dict[str, Any]]  # in `metrics:`, where a simple one cannot sit


def _latest_metrics(parsed: Any) -> _LatestMetrics:
    nested = [entry for kind, entry in latest_spec_entries(parsed) if kind == "metric"]
    written = parsed.get("metrics") if isinstance(parsed, dict) else None
    return _LatestMetrics(
        nested, [entry for entry in written or [] if _is_latest_metric(entry)]
    )


def _spellings(parsed: Any) -> set[bool]:
    """The spellings a document writes semantics in: ``True`` for dbt's latest
    spec, ``False`` for the older one, both for a file that holds both."""

    if not isinstance(parsed, dict):
        return set()
    found = {_is_latest_metric(entry) for entry in _list(parsed.get("metrics"))}
    if parsed.get("semantic_models"):
        found.add(False)
    if latest_spec_entries(parsed):
        found.add(True)
    return found


def _not_lists(path: str, parsed: Any) -> list[str]:
    """The sections a document writes as something other than a list, each of
    which dbt refuses. An empty key (``metrics:`` with no value) reads as an
    absent one. A root config file has no sections: in ``dbt_project.yml`` the
    same keys configure resources, and in ``profiles.yml`` one can name a
    profile."""

    if path in _ALLOWED_ROOT_FILES or not isinstance(parsed, dict):
        return []
    return [
        key
        for key in ("semantic_models", "metrics", "models")
        if parsed.get(key) is not None and not isinstance(parsed[key], list)
    ]


def _check_sections(path: str, parsed: dict[str, Any]) -> None:
    """Refuse a document this payload writes whose sections are not lists of
    entries named in text, before anything reads it: the readers here iterate
    them as they are."""

    for key in _not_lists(path, parsed):
        raise EditValidationError(
            f"{path}: '{key}' must be a list, got {type(parsed[key]).__name__}"
        )
    if problem := _invalid_name(parsed):
        raise EditValidationError(f"{path}: {problem}")


def _invalid_name(parsed: dict[str, Any]) -> str | None:
    for key in ("semantic_models", "metrics"):
        for entry in parsed.get(key) or []:
            name = entry.get("name") if isinstance(entry, dict) else None
            if name is not None and not isinstance(name, str):
                return f"an entry of '{key}' needs a name that is text, got {name!r}"
    return None


def _readable_entries(parsed: Any) -> tuple[Any, str | None]:
    """Keep valid siblings visible when a whole-file edit repairs a bad name."""

    if not isinstance(parsed, dict) or not (problem := _invalid_name(parsed)):
        return parsed, None
    clean = parsed.copy()
    for key in ("semantic_models", "metrics"):
        if key in parsed:
            clean[key] = [
                entry
                for entry in parsed[key] or []
                if isinstance(entry, dict) and isinstance(entry.get("name"), str)
            ]
    return clean, problem


def _latest_semantic_enabled(model: dict[str, Any]) -> bool:
    """Whether the latest-spec reader takes a model's nested semantics."""

    semantic = model.get("semantic_model")
    if isinstance(semantic, dict):
        semantic = semantic.get("enabled", True)
    return semantic is True


def _nested_invalid_name(parsed: Any) -> str | None:
    """Find malformed nested names the reader filters out before callers see them."""

    models = parsed.get("models") if isinstance(parsed, dict) else None
    if not isinstance(models, list):
        return None
    for model in models:
        if not isinstance(model, dict):
            continue
        semantic = model.get("semantic_model")
        metrics = model.get("metrics")
        if _latest_semantic_enabled(model) and (
            not isinstance(model.get("name"), str) or not model.get("name")
        ):
            return (
                "a model with semantic definitions needs a name that is text, "
                f"got {model.get('name')!r}"
            )
        if isinstance(semantic, dict):
            name = semantic.get("name")
            if name is not None and not isinstance(name, str):
                return f"nested semantic_model needs a name that is text, got {name!r}"
        if isinstance(metrics, list):
            for metric in metrics:
                if not isinstance(metric, dict):
                    continue
                name = metric.get("name")
                if not isinstance(name, str) or not name:
                    return f"nested metric needs a name that is text, got {name!r}"
    return None


def _check_latest_spec(path: str, parsed: dict[str, Any]) -> None:
    """What dex reads out of the latest spec has to be there to read: names, a
    list of inputs, and each metric's parts where dbt takes them. dbt's parse
    refuses every one of these too; the rest of the shape is left to it."""

    models = parsed.get("models")
    nested: list[dict[str, Any]] = []
    for model in models if isinstance(models, list) else []:
        if not isinstance(model, dict):
            continue
        semantic = model.get("semantic_model")
        named = semantic.get("name") if isinstance(semantic, dict) else None
        if named is not None and not isinstance(named, str):
            raise EditValidationError(
                f"{path}: the semantic_model of '{model.get('name')}' needs a name "
                f"that is text, not {named!r}"
            )
        # The reader passes over what it cannot read, so an entry of any other
        # shape would leave the plan with nothing said.
        if _latest_semantic_enabled(model) and not isinstance(model.get("name"), str):
            raise EditValidationError(
                f"{path}: a model with a semantic_model needs a name that is text, "
                f"got {model.get('name')!r}"
            )
        written = model.get("metrics") or []
        if not isinstance(written, list) or not all(
            isinstance(entry, dict) for entry in written
        ):
            raise EditValidationError(
                f"{path}: metrics under model '{model.get('name')}' must be a list "
                "of metric entries"
            )
        nested.extend(written)
    top_level = _latest_metrics(parsed).top_level

    for entry in [*nested, *top_level]:
        name = entry.get("name")
        if not isinstance(name, str) or not name:
            raise EditValidationError(
                f"{path}: metric entry needs a name that is text, got {name!r}"
            )
        for key in ("input_metrics", "metrics"):
            if entry.get(key) is not None and not isinstance(entry[key], list):
                raise EditValidationError(
                    f"{path}: metric '{name}': {key} must be a list of metrics"
                )
    for entry in nested:
        if "type_params" in entry:
            raise EditValidationError(
                f"{path}: metric '{entry['name']}' is nested under a model and "
                "carries type_params, which dbt's latest YAML spec does not have; "
                "write its keys on the metric itself"
            )
    for entry in top_level:
        if "agg" in entry:
            raise EditValidationError(
                f"{path}: metric '{entry['name']}' aggregates a column, so in "
                "dbt's latest YAML spec it goes under its model's metrics:, not in "
                "the top-level metrics:"
            )


def validate_semantic_yaml(path: str, parsed: dict[str, Any]) -> list[str]:
    """Validate one semantic YAML document. Returns warnings; raises on failure.

    MetricFlow's schemas describe the older spelling only (its metric schema
    requires ``type_params``), so what a document writes in dbt's latest spec
    gets a structural check and a warning that says dbt's parse is its validator.
    """

    _check_sections(path, parsed)
    _check_latest_spec(path, parsed)
    semantic_models = parsed.get("semantic_models") or []
    written = parsed.get("metrics") or []
    metrics = [entry for entry in written if not _is_latest_metric(entry)]
    latest = _latest_metrics(parsed)
    has_latest = bool(latest_spec_entries(parsed) or latest.top_level)
    if not semantic_models and not metrics and not has_latest:
        raise EditValidationError(
            f"{path}: semantic YAML must declare semantic_models or metrics, or a "
            "semantic_model under a model in models: (dbt's latest YAML spec)"
        )
    if problems := annotation_problems({"metrics": [*written, *latest.nested]}):
        raise EditValidationError(f"{path}: " + "; ".join(problems))

    warnings: list[str] = []
    if has_latest:
        warnings.append(
            f"{path}: MetricFlow's schemas do not cover dbt's latest YAML spec, so "
            "what this file writes in it got a structural check only; dbt's own "
            "parse is what validates it"
        )
    if not semantic_models and not metrics:
        return warnings

    validators = _metricflow_validators()
    if validators is None:
        _structural_check(path, semantic_models, metrics)
        return [
            *warnings,
            "metricflow is not installed (neither metricflow_semantic_interfaces "
            "nor dbt_semantic_interfaces could be imported); semantic YAML got a "
            "structural check only. Install the 'semantic' extra "
            "(exmergo-dex-core[semantic]) to validate against MetricFlow's schemas.",
        ]
    metric_validator, semantic_model_validator = validators

    for entry in semantic_models:
        if not isinstance(entry, dict) or not entry.get("name"):
            raise EditValidationError(f"{path}: semantic model entry needs a name")
        if not entry.get("model"):
            raise EditValidationError(
                f"{path}: semantic model '{entry['name']}' needs a model: ref(...)"
            )
        # dbt schema files say `model: ref(...)`; MetricFlow's schema speaks the
        # compiled `node_relation` instead, so validate the entry minus `model`.
        body = {k: v for k, v in entry.items() if k != "model"}
        _validate_with(
            semantic_model_validator, body, path, f"semantic model '{entry['name']}'"
        )
    for entry in metrics:
        if not isinstance(entry, dict) or not entry.get("name"):
            raise EditValidationError(f"{path}: metric entry needs a name")
        _validate_with(metric_validator, entry, path, f"metric '{entry['name']}'")
    return warnings


class SemanticNamespace(NamedTuple):
    """Every name the semantic layer can address, split by role.

    ``metrics`` includes the implicit metric a ``create_metric: true`` measure
    declares: dbt's parser sees those even though no ``metrics:`` entry exists,
    so collision checks and reference resolution must see them too.
    """

    semantic_models: set[str]
    metrics: set[str]
    measures: set[str]


def collect_namespace(documents: Iterable[Any]) -> SemanticNamespace:
    """Gather the semantic namespace declared by the given parsed YAML documents."""

    semantic_models: set[str] = set()
    metrics: set[str] = set()
    measures: set[str] = set()
    for parsed in documents:
        for kind, entry in latest_spec_entries(parsed):
            # A latest-spec semantic model's measures stand for its simple
            # metrics, so only its name and the metrics' names are declared.
            if not isinstance(entry["name"], str):
                continue
            (metrics if kind == "metric" else semantic_models).add(entry["name"])
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("semantic_models") or []:
            if not isinstance(entry, dict) or not entry.get("name"):
                continue
            semantic_models.add(entry["name"])
            for measure in _list(entry.get("measures")):
                if not isinstance(measure, dict) or not isinstance(
                    measure.get("name"), str
                ):
                    continue
                measures.add(measure["name"])
                if measure.get("create_metric"):
                    metrics.add(measure["name"])
        for entry in parsed.get("metrics") or []:
            if isinstance(entry, dict) and entry.get("name"):
                metrics.add(entry["name"])
    return SemanticNamespace(semantic_models, metrics, measures)


def project_namespace(view: DbtProjectView) -> SemanticNamespace:
    """The semantic namespace already declared across the project's YAML files."""

    documents = []
    for source in view.files.values():
        if not source.path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(source.content)
        except yaml.YAMLError:
            continue  # a broken hand-written file is not this command's problem
        if source.path not in _ALLOWED_ROOT_FILES and not _not_lists(
            source.path, parsed
        ):
            documents.append(_readable_entries(parsed)[0])
    return collect_namespace(documents)


def existing_semantic_names(view: DbtProjectView) -> set[str]:
    """Names of semantic models and metrics already declared in the project."""

    ns = project_namespace(view)
    return ns.semantic_models | ns.metrics


# A definition is addressed by role and name, never by name alone. The two
# namespaces are merged for collision checks (dbt resolves a reference against
# both), but a metric and a semantic model that happen to share a name are
# different objects, and comparing one against the other would report a change
# that is really a category error.
DefinitionKey = tuple[str, str]


class SkippedSemanticFile(NamedTuple):
    """A semantic YAML file the read could not use, with the reason.

    A file that does not parse, or whose section is not a list, declares nothing
    the namespace can see, but it is not empty either: definitions inside it are
    real and merely invisible to the read. Reporting the skip is what lets a
    refusal say the file is unreadable instead of claiming a definition that
    lives in it is absent.
    """

    path: str
    reason: str


class NestedDefinition(NamedTuple):
    """Where dbt's latest spec writes a definition: a file, and the model whose
    entry holds it."""

    path: str
    model: str


class SemanticDefinitions(NamedTuple):
    """The definitions a project view declares, plus the files left unread.

    ``definitions`` is keyed by role and name; ``skipped`` lists every YAML
    file that could not be read, so a name that reads as absent can be told apart
    from one the read could not see. ``nested`` maps each definition written
    under a model in dbt's latest YAML spec to every place that writes it, and
    ``top_level`` names the ones written in a top-level block.
    """

    definitions: dict[DefinitionKey, tuple[str, dict[str, Any]]]
    skipped: list[SkippedSemanticFile]
    nested: Mapping[DefinitionKey, Sequence[NestedDefinition]] = MappingProxyType({})
    top_level: frozenset[DefinitionKey] = frozenset()
    invalid_names: Mapping[str, str] = MappingProxyType({})


def _definition_entries(parsed: Any) -> list[tuple[str, dict[str, Any]]]:
    """A document's definitions in both spellings, as they compare to each other.

    Two things about a latest-spec entry differ from what the reader returns. A
    metric carries the model it sits under, since moving it changes what it
    measures. A semantic model drops the measures the reader lists for lineage,
    or it would read as changed whenever a metric beside it is.
    """

    latest = latest_spec_entries(parsed)
    entries = document_semantic_entries(parsed)
    entries = entries[: len(entries) - len(latest)]  # the latest spec's come last
    owner = None
    for kind, entry in latest:
        if kind == "semantic_model":
            owner = entry["model"]  # its metrics follow it
            entry = {key: value for key, value in entry.items() if key != "measures"}
        else:
            entry = {**entry, "model": owner}
        entries.append((kind, entry))
    return entries


def _nested_names(parsed: Any) -> list[tuple[str, str, str]]:
    """Each latest-spec definition of a document as ``(model, kind, name)``."""

    models = parsed.get("models") if isinstance(parsed, dict) else None
    return [
        (model["name"], kind, entry["name"])
        for model in (models if isinstance(models, list) else [])
        for kind, entry in latest_spec_entries({"models": [model]})
        if isinstance(entry["name"], str)
    ]


def project_definitions(view: DbtProjectView) -> SemanticDefinitions:
    """Every definition the project declares, keyed by role and name.

    The value is the file that declares it and its parsed body, which is what
    makes "did this edit actually change anything" answerable. Measures are not
    included: they are addressed inside their semantic model, so the model's own
    comparison already covers them.

    A duplicate name across two files is the project's own bug and dbt will
    refuse it; whichever file is read last wins here, because there is no right
    answer and this function is not the place to raise about it.

    A file that does not parse contributes no definitions, and is reported in
    ``skipped`` rather than passed over silently: a caller that would otherwise
    say a name is "not in the project" can say the file holding it could not be
    read instead, which is the difference between looking for a missing
    definition and fixing a syntax error.
    """

    definitions: dict[DefinitionKey, tuple[str, dict[str, Any]]] = {}
    skipped: list[SkippedSemanticFile] = []
    nested: dict[DefinitionKey, list[NestedDefinition]] = {}
    top_level: set[DefinitionKey] = set()
    invalid_names: dict[str, str] = {}
    for source in view.files.values():
        if not source.path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(source.content)
        except yaml.YAMLError as exc:
            mark = getattr(exc, "problem_mark", None)
            where = f" at line {mark.line + 1}" if mark is not None else ""
            skipped.append(
                SkippedSemanticFile(source.path, f"does not parse as YAML{where}")
            )
            continue
        if source.path in _ALLOWED_ROOT_FILES:
            continue
        if wrong := _not_lists(source.path, parsed):
            reason = f"not a list: {', '.join(wrong)}"
            skipped.append(SkippedSemanticFile(source.path, reason))
            continue
        parsed, problem = _readable_entries(parsed)
        problem = problem or _nested_invalid_name(parsed)
        if problem:
            invalid_names[source.path] = problem
        for kind, entry in _definition_entries(parsed):
            if not isinstance(entry["name"], str):
                invalid_names[source.path] = (
                    f"nested {kind} needs a name that is text, got {entry['name']!r}"
                )
                continue
            definitions[(kind, entry["name"])] = (source.path, entry)
        latest = latest_spec_entries(parsed)
        written = document_semantic_entries(parsed)
        top_level.update(
            (kind, entry["name"])
            for kind, entry in written[: len(written) - len(latest)]
        )
        for model, kind, name in _nested_names(parsed):
            nested.setdefault((kind, name), []).append(
                NestedDefinition(source.path, model)
            )
    return SemanticDefinitions(
        definitions,
        skipped,
        MappingProxyType(nested),
        frozenset(top_level),
        invalid_names,
    )


def _unreadable_note(skipped: Sequence[SkippedSemanticFile]) -> str:
    """The clause a refusal appends when the read skipped files.

    It names each file and why it could not be read, and says the definitions
    inside are invisible, so a "not in the project" verdict is not confused
    with "the file holding it is broken".
    """

    if not skipped:
        return ""
    files = "; ".join(f"{s.path} could not be read ({s.reason})" for s in skipped)
    pronoun = "it" if len(skipped) == 1 else "them"
    return f"; {files}, so definitions in {pronoun} are not visible"


def unread_file_warnings(view: DbtProjectView, edited: set[str]) -> list[str]:
    """Name each file the checks above passed over, since a plan stored without
    dbt's parse would otherwise say nothing of it. A file the payload rewrites is
    left out: what it held is what the plan replaces."""

    project = project_definitions(view)
    return [
        f"{skipped.path} could not be read ({skipped.reason}), so this plan was "
        "not checked against what it declares"
        for skipped in project.skipped
        if skipped.path not in edited
    ] + [
        f"{path}: skipped entries with invalid names ({reason})"
        for path, reason in project.invalid_names.items()
        if path not in edited
    ]


def time_spine_warning(
    view: DbtProjectView, parsed_edits: list[dict[str, Any]]
) -> str | None:
    """Warn when semantic YAML lands in a project with no MetricFlow time spine.

    dbt refuses to parse a project that has semantic models but no time spine
    model, so a first semantic plan applied without one produces a project that
    cannot build. The engine cannot author the model itself (propose-don't-impose), so
    it warns at plan time instead of letting the build be the first signal.
    """

    def declares_spine(parsed: Any) -> bool:
        if not isinstance(parsed, dict):
            return False
        return any(
            isinstance(entry, dict) and "time_spine" in entry
            for entry in _list(parsed.get("models"))
        )

    if any(declares_spine(parsed) for parsed in parsed_edits):
        return None
    for source in view.files.values():
        if not source.path.endswith((".yml", ".yaml")):
            continue
        try:
            parsed = yaml.safe_load(source.content)
        except yaml.YAMLError:
            continue
        if declares_spine(parsed):
            return None
    return (
        "the project has no MetricFlow time spine; dbt cannot parse semantic "
        "models without one. Author a day-grain date model (for example "
        "models/metricflow_time_spine.sql) plus its YAML with a `time_spine:` "
        "config before building"
    )


def check_mode(
    mode: str,
    parsed_edits: Sequence[tuple[str, dict[str, Any]]],
    view: DbtProjectView,
    *,
    scope: set[DefinitionKey] | None = None,
    removed: Sequence[DefinitionKey] | None = None,
) -> dict[str, list[str]]:
    """Classify every proposed name; enforce the strict modes.

    ``define`` refuses existing names and ``update`` refuses new ones (both are
    typo guards); ``plan`` accepts a mix, so one payload can evolve existing
    definitions and add the helpers they depend on.

    Three classes, not two: ``defined`` is new to the project, ``updated``
    genuinely differs from what is on disk, and ``unchanged`` is re-stated
    content identical to the current definition in the same file. The third
    class exists because the whole-file edit unit makes re-stating the untouched
    definitions the normal way to add one, so name membership alone reports a
    two-object change as a thirty-object one and buries the real blast radius in
    the place a reviewer looks to confirm it.

    Equality is over the parsed structure, so key order and formatting are not
    changes but list order is: a reordered ``dimensions:`` block is a real diff
    and reads as one. The same-file requirement is deliberate. Identical content
    landing in a different file is a move, the diff for it is real, and calling
    that unchanged would be the same lie pointing the other way.

    ``parsed_edits`` pairs each edit's project-relative path with its parsed
    document, because a definition's identity here includes where it lives.

    ``scope`` narrows the classification to definitions the caller actually
    named. A per-definition payload is lowered to whole-file edits before it
    gets here, so without it the file's other definitions would be classified
    too, and a two-definition payload would report the file's other twenty-five
    as ``unchanged``: a quieter version of the noise this class exists to remove.

    ``removed`` names what the payload deletes, which is a fourth class rather
    than a value of the other three: a removal states no content, so there is
    nothing to compare it against, and it is the one class a reviewer has to
    read before approving. ``define`` refuses one outright, because a verb whose
    job is to add a name cannot coherently take one away in the same call.
    """

    if removed and mode == "define":
        raise EditValidationError(
            "semantic define adds definitions and does not remove them: "
            f"{', '.join(sorted(name for _kind, name in removed))}; use "
            "`semantic update` or `semantic plan` to remove one"
        )

    existing = existing_semantic_names(view)
    on_disk = project_definitions(view)

    proposed: set[str] = set()
    # Tracked per name rather than per role, because the envelope classifies
    # names: one name can be proposed as both a semantic model and a metric, and
    # a change to either half is a change to the name.
    matched: set[str] = set()
    differed: set[str] = set()
    for path, parsed in parsed_edits:
        if not isinstance(parsed, dict):
            continue
        _check_sections(path, parsed)
        _check_latest_spec(path, parsed)
        for kind, entry in _definition_entries(parsed):
            name = entry["name"]
            if scope is not None and (kind, name) not in scope:
                continue
            proposed.add(name)
            current = on_disk.definitions.get((kind, name))
            if current is None:
                # No counterpart in this role. Either the name is new (it
                # lands in `defined`) or it exists only in the other role,
                # which makes this entry an addition, so nothing to match.
                continue
            (matched if current == (path, entry) else differed).add(name)

    if mode == "define":
        clashes = sorted(proposed & existing)
        if clashes:
            raise EditValidationError(
                f"already defined in the project: {', '.join(clashes)}; use "
                "`semantic update` to evolve an existing definition, or "
                "`semantic plan` to mix new and existing names"
            )
    elif mode == "update":
        missing = sorted(proposed - existing)
        if missing:
            raise EditValidationError(
                f"not defined in the project: {', '.join(missing)}; use "
                "`semantic define` to add a new definition, or "
                "`semantic plan` to mix new and existing names"
                + _unreadable_note(on_disk.skipped)
            )

    # Unchanged means every proposed entry for the name matched. One half of a
    # dual-role name differing makes the name updated, so `differed` subtracts.
    evolving = proposed & existing
    unchanged = (matched - differed) & evolving
    return {
        "defined": sorted(proposed - existing),
        "updated": sorted(evolving - unchanged),
        "unchanged": sorted(unchanged),
        "removed": sorted({name for _kind, name in removed or ()}),
    }


def check_references(parsed_edits: list[dict[str, Any]], view: DbtProjectView) -> None:
    """Resolve every metric input against the merged namespace (project plus
    the proposed edits, so references across edits in one payload work).

    The jsonschema validation is shape-only: a metric whose input names nothing
    real still passes it and then fails ``dbt build`` two commands later. The
    load-bearing rule is dbt's: ratio and derived inputs reference *metrics*,
    not measures, and a measure only becomes a metric via ``create_metric``.
    All problems are collected and raised together so one round-trip fixes the
    payload.
    """

    project_ns = project_namespace(view)
    proposed_ns = collect_namespace(parsed_edits)
    metrics = project_ns.metrics | proposed_ns.metrics
    measures = project_ns.measures | proposed_ns.measures

    problems: list[str] = []

    def metric_ref(metric_name: str, role: str, value: Any) -> None:
        name = _ref_name(value)
        if name is None or name in metrics:
            return
        if name in measures:
            problems.append(
                f"metric '{metric_name}': {role} '{name}' is a measure, not a "
                "metric; add create_metric: true to the measure or reference "
                "a metric"
            )
        else:
            problems.append(
                f"metric '{metric_name}': {role} references unknown metric '{name}'"
            )

    def measure_ref(metric_name: str, role: str, value: Any) -> None:
        name = _ref_name(value)
        if name is not None and name not in measures:
            problems.append(
                f"metric '{metric_name}': {role} references unknown measure '{name}'"
            )

    for parsed in parsed_edits:
        if not isinstance(parsed, dict):
            continue
        for entry in parsed.get("metrics") or []:
            if not isinstance(entry, dict) or not entry.get("name"):
                continue
            name = entry["name"]
            metric_type = str(entry.get("type", "")).lower()
            params = entry.get("type_params")
            if not isinstance(params, dict):
                continue
            if metric_type in {"simple", "cumulative"}:
                measure_ref(name, "measure", params.get("measure"))
            elif metric_type == "ratio":
                metric_ref(name, "numerator", params.get("numerator"))
                metric_ref(name, "denominator", params.get("denominator"))
            elif metric_type == "derived":
                for input_metric in _list(params.get("metrics")):
                    metric_ref(name, "input metric", input_metric)
            elif metric_type == "conversion":
                conversion = params.get("conversion_type_params")
                if isinstance(conversion, dict):
                    measure_ref(name, "base_measure", conversion.get("base_measure"))
                    measure_ref(
                        name, "conversion_measure", conversion.get("conversion_measure")
                    )
            # Unknown metric types are left to the schema validator and dbt.
        for entry in (e for group in _latest_metrics(parsed) for e in group):
            # In the latest spec every input is a metric; the measure the reader
            # lists for a simple one is itself.
            for read in metric_inputs(entry)[1]:
                metric_ref(str(entry.get("name")), "input metric", read)
    if problems:
        raise EditValidationError(
            "; ".join(problems) + _unreadable_note(project_definitions(view).skipped)
        )


def cumulative_period_agg_warnings(parsed_edits: list[dict[str, Any]]) -> list[str]:
    """Warn when a cumulative metric omits ``period_agg``.

    MetricFlow fills ``first`` when ``cumulative_type_params.period_agg`` is
    absent. At week or month grain the metric then reports that period's first
    day, and the schema still accepts the metric, so plan time is the signal.
    dbt fills the same default for the latest spec's ``period_agg``, which sits
    on the metric.
    """

    warnings: list[str] = []
    for parsed in parsed_edits:
        if not isinstance(parsed, dict):
            continue
        for entry in [*(parsed.get("metrics") or []), *_latest_metrics(parsed).nested]:
            if not isinstance(entry, dict) or not entry.get("name"):
                continue
            if str(entry.get("type", "")).lower() != "cumulative":
                continue
            params = entry.get("type_params")
            cumulative = (
                params.get("cumulative_type_params")
                if isinstance(params, dict)
                else entry
            )
            if isinstance(cumulative, dict) and "period_agg" in cumulative:
                value = cumulative.get("period_agg")
                if value is not None and not (
                    isinstance(value, str) and value.strip() == ""
                ):
                    continue
            name = entry["name"]
            warnings.append(
                f"metric '{name}' is cumulative with no period_agg; MetricFlow "
                "defaults to 'first', so at week or month grain it reports each "
                "period's first day, not its last. Set period_agg: last for a "
                "running total."
            )
    return warnings


def check_removals(
    removed: Sequence[DefinitionEdit],
    edits: Sequence[tuple[str, str]],
    view: DbtProjectView,
) -> None:
    """Refuse a removal the surviving project still reads, atomically.

    The whole-plan delete guard in :mod:`.plans` asks this question about files
    and ``ref()``; it cannot answer it here, because a definition removal deletes
    no file, and the name it takes away is a *name in YAML* inside a file that
    survives. So the same shape is repeated one namespace over: the project
    *after* this payload is computed in memory (the spliced files overlaid on the
    current ones) and every metric left standing is re-resolved against it. A
    payload that removes a metric together with the metrics that read it is
    accepted; removing it alone is refused, naming each reader and its file, so
    the fix is to add those definitions' own removals or updates to this same
    payload. Order inside the payload does not matter, because the guard reads
    the end state rather than the sequence.

    A removed semantic model takes its measures with it, and a ``create_metric``
    measure is addressable as a metric, so both namespaces are checked. A name
    the payload re-declares elsewhere orphans nothing and is not reported, which
    is what makes a move expressible as a removal plus an addition.

    The references read are the metric inputs, which is the same vocabulary
    ``transform references`` reports as ``metric_input_measure`` and
    ``metric_input_metric``, so the guard and the report agree about what counts
    as reading a name. Anything a reference index cannot see statically is left
    to dbt's parser, which every semantic plan runs: a ``Metric()`` call inside a
    filter string is the case that matters, and guessing at one here would trade
    a precise refusal for an unreliable one.

    **Refusing rather than warning** is the decision, and dbt is the reason. A
    dangling metric input fails ``dbt parse``, the gate every semantic plan
    already passes through, so warning instead would change nothing except where
    that gate is off (``--no-parse``, or no dbt installed), and there it would
    store a plan dex knows cannot be applied. ``maintain semantic`` reports
    dangling references too, but detection after the fact is the tool for drift
    that arrived from the warehouse on its own, not for a break this command is
    in the middle of authoring.

    Scoped to *declared* removals. A whole-file payload (``--edits-file``) that
    simply omits a definition removes it too; that stays dbt's parser's to catch,
    because the file's own diff shows the omission, which is exactly the review a
    per-definition payload cannot give.
    """

    if not removed:
        return

    on_disk = project_definitions(view)
    metric_names: set[str] = set()
    measure_names: set[str] = set()
    for definition in removed:
        if definition.kind == "metric":
            metric_names.add(definition.name)
            continue
        _path, body = on_disk.definitions.get(
            (definition.kind, definition.name), ("", {})
        )
        for measure in body.get("measures") or []:
            if not isinstance(measure, dict) or not measure.get("name"):
                continue
            measure_names.add(measure["name"])
            if measure.get("create_metric"):
                metric_names.add(measure["name"])

    after = view.model_copy(
        update={
            "files": {
                **view.files,
                **{
                    path: SourceFile(
                        path=path, content=content, sha256=content_hash(content)
                    )
                    for path, content in edits
                },
            }
        }
    )
    surviving = project_namespace(after)
    gone = {
        "metric": metric_names - surviving.metrics,
        "measure": measure_names - surviving.measures,
    }
    if not any(gone.values()):
        return

    problems: list[str] = []
    remaining = project_definitions(after)
    for (kind, name), (path, body) in sorted(remaining.definitions.items()):
        if kind != "metric":
            continue
        measures, metrics = metric_inputs(body)
        if path in {place.path for place in remaining.nested.get((kind, name), ())}:
            # A latest-spec simple metric reads its own model's lineage measure
            # (#1790), never a measure a payload can remove. The path tells it
            # from a top-level metric of the same name that won the read.
            measures = []
        for role, reads in (("measure", measures), ("metric", metrics)):
            problems.extend(
                f"metric '{name}' in {path} still reads {role} '{read}'"
                for read in reads
                if read in gone[role]
            )
    if not problems:
        return
    raise EditValidationError(
        "this payload removes "
        + ", ".join(
            f"{definition.kind.replace('_', ' ')} '{definition.name}'"
            for definition in removed
        )
        + " but the project it leaves behind still reads what it removes: "
        + "; ".join(problems)
        + ". Add the definitions that drop those references to this same payload "
        "(or keep the definition)"
    )


def _ref_name(value: Any) -> str | None:
    """A metric/measure input is either a bare name or {name: ...}."""

    if isinstance(value, str):
        return value
    if isinstance(value, dict):
        name = value.get("name")
        return name if isinstance(name, str) else None
    return None


def _validate_with(
    validator: Any, document: dict[str, Any], path: str, label: str
) -> None:
    try:
        validator.validate(document)
    except Exception as exc:
        first_line = str(exc).splitlines()[0] if str(exc) else type(exc).__name__
        location = getattr(exc, "absolute_path", ())
        if location:
            parts: list[str] = []
            node: Any = document
            for segment in location:
                if isinstance(segment, int):
                    if parts:
                        parts[-1] += f"[{segment}]"
                    else:
                        parts.append(f"[{segment}]")
                    if isinstance(node, list) and 0 <= segment < len(node):
                        node = node[segment]
                    else:
                        node = None
                    if isinstance(node, dict) and isinstance(node.get("name"), str):
                        parts[-1] += f" ({node['name']!r})"
                else:
                    parts.append(str(segment))
                    node = node.get(segment) if isinstance(node, dict) else None
            label += " > " + " > ".join(parts)
        raise EditValidationError(f"{path}: {label}: {first_line}") from exc


def _structural_check(
    path: str, semantic_models: list[Any], metrics: list[Any]
) -> None:
    for entry in semantic_models:
        if (
            not isinstance(entry, dict)
            or not entry.get("name")
            or not entry.get("model")
        ):
            raise EditValidationError(
                f"{path}: each semantic model needs at least name and model"
            )
        measures = entry.get("measures")
        if measures is not None and not isinstance(measures, list):
            raise EditValidationError(
                f"{path}: semantic model '{entry['name']}': measures must be a "
                f"list, got {type(measures).__name__}"
            )
    for entry in metrics:
        if (
            not isinstance(entry, dict)
            or not entry.get("name")
            or not entry.get("type")
            or "type_params" not in entry
        ):
            raise EditValidationError(
                f"{path}: each metric needs at least name, type, and type_params"
            )
        params = entry["type_params"]
        inputs = params.get("metrics") if isinstance(params, dict) else None
        if inputs is not None and not isinstance(inputs, list):
            raise EditValidationError(
                f"{path}: metric '{entry['name']}': type_params.metrics must be a "
                f"list, got {type(inputs).__name__}"
            )


# --- the definition edit unit -------------------------------------------------

_TOP_LEVEL_KEY = {"semantic_model": "semantic_models", "metric": "metrics"}


class DefinitionEdit(NamedTuple):
    """One semantic model or metric, authored (or removed) on its own.

    ``content`` is the entry's body as a YAML mapping, not a list item: the
    caller writes ``name: revenue`` at column zero and the splice indents it to
    match its siblings. ``path`` may be ``None`` for a definition the project
    already declares, in which case it is rewritten where it already lives.

    A removal carries ``op`` ``DELETE``, and then there is no body to write:
    ``name`` is what the caller declared rather than what a body said, and
    ``content`` and ``parsed`` are empty. The op is dbt's own edit vocabulary
    (:class:`~..dbt_project.EditOp`) rather than a second spelling of it, so one
    word means the same thing in both payload units.

    ``model`` is the dbt model whose entry holds the definition in dbt's latest
    YAML spec. It sits beside the content rather than in it, so the content is
    still exactly what is written. A semantic model has no name of its own there
    unless ``semantic_model`` states one, so its ``name`` is the model's.
    """

    kind: str
    name: str
    content: str
    parsed: dict[str, Any]
    path: str | None = None
    op: EditOp = EditOp.UPSERT
    model: str | None = None


def parse_definition_payload(entries: Iterable[Any]) -> list[DefinitionEdit]:
    """Read the ``definitions`` payload into typed edits.

    The name of an authored definition is read from the content rather than
    declared beside it, so the two cannot disagree; an entry that declares one
    anyway is held to it rather than having it quietly ignored. A semantic model
    with a ``model`` is written in dbt's latest spec, whose content has no name:
    there it is what ``semantic_model`` names, or else the model.

    ``op`` is ``upsert`` (the default: create or update, carrying ``content``)
    or ``delete``, which declares the ``name`` and carries no content, there
    being no body to write. A removal has to be spelled out like that: nothing
    is ever removed for having gone unmentioned, or the property this unit
    exists for, that an unmentioned definition is untouched, would not hold.
    """

    parsed_entries: list[DefinitionEdit] = []
    seen: dict[DefinitionKey, int] = {}
    for index, entry in enumerate(entries):
        where = f"definitions[{index}]"
        if not isinstance(entry, dict):
            raise EditValidationError(f"{where}: each definition must be an object")
        kind = entry.get("kind")
        if kind not in _TOP_LEVEL_KEY:
            raise EditValidationError(
                f"{where}: kind must be one of {', '.join(sorted(_TOP_LEVEL_KEY))}, "
                f"got {kind!r}"
            )
        try:
            op = EditOp(entry.get("op") or EditOp.UPSERT.value)
        except ValueError as exc:
            raise EditValidationError(
                f"{where}: unknown op {entry.get('op')!r}: one of "
                + ", ".join(o.value for o in EditOp)
            ) from exc
        path = entry.get("path")
        if path is not None and not isinstance(path, str):
            raise EditValidationError(f"{where}: path must be a string")
        declared = entry.get("name")
        if declared is not None and not isinstance(declared, str):
            raise EditValidationError(f"{where}: name must be a string")
        model = entry.get("model")
        if model is not None and (not isinstance(model, str) or not model):
            raise EditValidationError(
                f"{where}: model must be the name of a dbt model, not {model!r}"
            )

        if op is EditOp.DELETE:
            # Both refusals show the accepted entry, since `name` is the field a
            # delete adds and `content` the one it drops (#1388).
            shape = f'{{"kind": "{kind}", "op": "delete", "name": "<name>"}}'
            if entry.get("content") is not None:
                raise EditValidationError(
                    f"{where}: a delete names the definition to remove and carries "
                    f"no content: {shape}"
                )
            if not declared:
                raise EditValidationError(
                    f"{where}: a delete needs the name of the definition to remove: "
                    f"{shape}"
                )
            definition = DefinitionEdit(kind, declared, "", {}, path, op, model)
        else:
            content = entry.get("content")
            if not isinstance(content, str) or not content.strip():
                raise EditValidationError(f"{where}: needs YAML content")
            try:
                body = yaml.safe_load(content)
            except yaml.YAMLError as exc:
                raise EditValidationError(f"{where}: invalid YAML: {exc}") from exc
            if kind == "semantic_model" and model and isinstance(body, dict):
                if uses_anchors_or_aliases(content):
                    raise EditValidationError(
                        f"{where}: content uses YAML anchors or aliases, and its keys "
                        "are placed one by one; write each value out"
                    )
                check_semantic_model(where, body)
                stated = body["semantic_model"]
                name = stated.get("name") if isinstance(stated, dict) else None
                name = name or model
            elif isinstance(body, dict) and "semantic_model" in body:
                raise EditValidationError(
                    f"{where}: content writes a semantic model in dbt's latest YAML "
                    "spec, which sits in a model's entry; name that model beside it, "
                    'as {"kind": "semantic_model", "model": "<model>", '
                    '"content": ...}'
                )
            elif isinstance(body, dict) and body.get("name"):
                name = body["name"]
            else:
                raise EditValidationError(
                    f"{where}: content must be a YAML mapping with a name; write the "
                    "definition's body alone, without the leading '- '"
                )
            if declared and declared != name:
                raise EditValidationError(
                    f"{where}: names '{declared}' but the content defines "
                    f"'{name}'; the content is the definition, so drop the "
                    "name or correct it"
                )
            definition = DefinitionEdit(kind, name, content, body, path, op, model)

        # One entry per definition. Two entries for the same name would make the
        # payload's meaning depend on the order it happens to be read in, and a
        # delete paired with an upsert of the same name has no meaning to pick.
        key = (definition.kind, definition.name)
        if key in seen:
            raise EditValidationError(
                f"{where}: {definition.kind} '{definition.name}' is already "
                f"definitions[{seen[key]}] in this payload; name each definition "
                "once"
            )
        seen[key] = index
        parsed_entries.append(definition)
    return parsed_entries


_KIND_PLURAL = {"semantic_model": "semantic models", "metric": "metrics"}


def splice_definitions(
    definitions: Sequence[DefinitionEdit],
    view: DbtProjectView,
    *,
    notes: list[str],
) -> list[tuple[str, str]]:
    """Lower per-definition edits into whole-file content, one entry per path.

    Every byte outside the definitions being written is preserved, which is the
    whole point: a YAML round trip through ``safe_dump`` would reformat the file
    and strip the comments a hand-written semantic layer depends on, producing a
    larger diff than the whole-file payload this unit replaces.

    A removal is lowered the same way, into the same unit: the file comes back
    without that one definition, as an ordinary content edit. Nothing downstream
    learns a second vocabulary for it, and the plan carries no file-level delete,
    which the semantic verbs refuse on purpose.

    Refuses rather than guesses. A file whose structure the line scanner cannot
    span safely is reported with ``--edits-file`` named as the way to edit it,
    and the spliced result is re-parsed and compared against the incoming body
    so a splice that landed in the wrong place cannot reach the plan store.

    Where a definition goes is :func:`_place`'s to say. One that goes under a
    model is written by :mod:`.nested_semantics`, which holds each edit to the
    same two promises, and a file left with no definition by such a removal is
    still its models' own documentation, so it stands.
    """

    on_disk = project_definitions(view)
    targets = [_place(d, view, on_disk, notes) for d in definitions]
    owners: dict[str, str] = {}
    for definition in definitions:
        if definition.kind == "semantic_model" and definition.model is not None:
            other = owners.setdefault(definition.model, definition.name)
            if other != definition.name:
                raise EditValidationError(
                    f"model '{definition.model}' holds one semantic model, and this "
                    f"payload names two for it: '{other}' and '{definition.name}'"
                )
    notes.extend(
        f"semantic_model '{definition.name}': column '{column}' writes "
        "`dimension: time`, and dbt drops the granularity beside it; write "
        "`dimension: {type: time}`"
        for definition in definitions
        if definition.kind == "semantic_model" and definition.model is not None
        for column in ungrained_time_dimensions(definition.parsed)
    )

    spliced: list[tuple[str, str]] = []
    for path in dict.fromkeys(target.path for target in targets):
        source = view.files.get(path)
        text = source.content if source is not None else ""
        applied = [t for t in targets if t.path == path]
        nested = [t for t in applied if t.model is not None]
        top_level = [t.definition for t in applied if t.model is None]
        held = _loaded(text)
        if isinstance(held, dict):
            # A section of another shape has no place for an entry: the splice would
            # write the key a second time, and YAML keeps only the last.
            _check_sections(path, held)
        # Read before any edit: a file that holds both spellings takes either, also
        # where this payload removes the last of one before it adds another.
        mixed = _spellings(held) == {True, False}
        if nested:
            _reject_unspannable(path, text)
        for target in nested:
            text = _write_nested(path, text, target.definition, str(target.model))
            if target.definition.op is not EditOp.DELETE:
                _refuse_unbuilt_model(target.definition, str(target.model), view)
        for model in dict.fromkeys(str(t.model) for t in nested):
            refuse_ignored_metrics(path, text, model)
        for definition in top_level:
            if not mixed:
                _refuse_mixing(path, text, definition)
            text = (
                _remove_entry(path, text, definition)
                if definition.op is EditOp.DELETE
                else _splice_entry(path, text, definition)
            )
        removals = [d for d in top_level if d.op is EditOp.DELETE]
        # A file emptied of its semantic content is a file-level question this
        # unit has no answer for: whether what is left should stay as plain model
        # documentation or go away entirely is the caller's call, and both are
        # whole-file edits. Refusing here also gets ahead of the semantic_yml
        # validator, which would otherwise refuse the same edit for a reason
        # ("must declare semantic_models or metrics") that says nothing about the
        # removal that caused it.
        if removals and not nested and not declares_semantics(text):
            raise EditValidationError(
                f"{path}: removing "
                + ", ".join(f"{d.kind} '{d.name}'" for d in removals)
                + " would leave this file declaring no semantic model or metric at "
                "all. Emptying or deleting a file is a whole-file edit: use "
                '`transform plan --edits-file` (with `"op": "delete"` to remove the '
                "file), or keep one definition in it"
            )
        _verify_splice(path, text, top_level)
        spliced.append((path, text))
    return spliced


class _Target(NamedTuple):
    """Where one definition is written: a file, and in dbt's latest spec the
    model whose entry holds it (``None`` for a top-level block)."""

    path: str
    definition: DefinitionEdit
    model: str | None = None


def _place(
    definition: DefinitionEdit,
    view: DbtProjectView,
    on_disk: SemanticDefinitions,
    notes: list[str],
) -> _Target:
    """The one place this definition belongs, or a refusal that says why not.

    A name the project declares is edited where it is, whatever the entry says.
    A new one goes under the ``model`` it names, or to a top-level block.
    """

    label = f"{definition.kind} '{definition.name}'"
    key = (definition.kind, definition.name)
    places = on_disk.nested.get(key, ())
    if len(places) + (key in on_disk.top_level) > 1:
        where = [f"under model '{p.model}' in '{p.path}'" for p in places]
        if key in on_disk.top_level:
            where.append("in a top-level block")
        raise EditValidationError(
            f"{label} is declared more than once ({', '.join(where)}), which dbt "
            f"refuses, so there is no one definition to edit; leave one, with "
            f"{_WHOLE_FILE_EDIT}"
        )
    if places:
        (place,) = places
        if definition.model not in (None, place.model):
            raise EditValidationError(
                f"{label} is written under model '{place.model}' in '{place.path}', "
                f"not under '{definition.model}'; drop the model to edit it there. "
                f"Moving it is {_WHOLE_FILE_EDIT}"
            )
        _hold_path(definition, place.path)
        _one_entry(place.model, _entry_homes(view, place.model), label)
        _refuse_older_body(definition, f"is written under model '{place.model}'")
        return _Target(place.path, definition, place.model)

    current = on_disk.definitions.get(key)
    if definition.op is EditOp.DELETE and current is None and definition.model:
        # A metric dbt ignores is not in the read, and its model says where it is.
        for home in _entry_homes(view, definition.model):
            if definition.kind == "metric" and ignored_keys(
                view.files[home].content, definition.model, definition.name
            ):
                _hold_path(definition, home)
                return _Target(home, definition, definition.model)
    if definition.op is EditOp.DELETE and current is None:
        raise EditValidationError(
            f"{label} is not declared in the project, so there is nothing to remove"
            + _unreadable_note(on_disk.skipped)
        )
    if current is not None:
        if definition.model is not None:
            raise EditValidationError(
                f"{label} is declared in a top-level block of '{current[0]}', not "
                f"under model '{definition.model}'; moving it is {_WHOLE_FILE_EDIT}"
            )
        _hold_path(definition, current[0])
        return _Target(current[0], definition)
    if definition.model is not None:
        return _place_under_model(definition, definition.model, view, on_disk, notes)
    return _place_top_level(definition, on_disk, notes)


def _hold_path(definition: DefinitionEdit, home: str) -> None:
    """Refuse a path that is not where the definition already lives."""

    if definition.path in (None, home):
        return
    label = f"{definition.kind} '{definition.name}'"
    if definition.op is EditOp.DELETE:
        raise EditValidationError(
            f"{label} is declared in '{home}', not '{definition.path}'; drop the "
            "path and the removal lands where the definition actually lives"
        )
    raise EditValidationError(
        f"{label} is declared in '{home}' but this edit targets "
        f"'{definition.path}'. Writing it to both would duplicate the name; move a "
        "definition with whole-file edits (--edits-file) so the removal and the "
        "addition land in one plan"
    )


def _refuse_older_body(definition: DefinitionEdit, where: str) -> None:
    """Refuse the older spelling for what goes under a model: dbt takes only the
    latest there, and nothing here translates one into the other."""

    if definition.op is EditOp.DELETE:
        return
    label = f"{definition.kind} '{definition.name}'"
    if definition.kind == "semantic_model" and definition.model is None:
        raise EditValidationError(
            f"{label} {where}, in dbt's latest YAML spec; send its semantic keys "
            "alone, with that `model` beside the content"
        )
    if "type_params" in definition.parsed:
        raise EditValidationError(
            f"{label} {where}, in dbt's latest YAML spec, which has no type_params; "
            "write its keys on the metric itself"
        )


def _place_under_model(
    definition: DefinitionEdit,
    model: str,
    view: DbtProjectView,
    on_disk: SemanticDefinitions,
    notes: list[str],
) -> _Target:
    """A new definition's place in ``model``'s entry. dbt takes one entry per
    model, so the file that holds it is the only one the definition can go to."""

    label = f"{definition.kind} '{definition.name}'"
    _refuse_older_body(definition, f"goes under model '{model}'")
    if definition.kind == "semantic_model":
        held = [
            name
            for (kind, name), places in on_disk.nested.items()
            if kind == "semantic_model" and model in {p.model for p in places}
        ]
        if held:
            raise EditValidationError(
                f"model '{model}' already holds semantic model '{held[0]}', which "
                f"this would replace with '{definition.name}'; renaming it is "
                f"{_WHOLE_FILE_EDIT}"
            )
    homes = _entry_homes(view, model)
    _one_entry(model, homes, label)
    if not homes:
        _refuse_unbuilt_model(definition, model, view)
        if definition.path is None:
            raise EditValidationError(
                f"model '{model}' has no YAML entry to write {label} in: give it a "
                "path" + _unreadable_note(on_disk.skipped)
            )
        source = view.files.get(definition.path)
        if source is not None and _spellings(_loaded(source.content)) == {False}:
            _refuse_other_spelling(definition.path, label, True)
        return _Target(definition.path, definition, model)
    (home,) = homes
    if definition.path not in (None, home):
        raise EditValidationError(
            f"model '{model}' has its YAML entry in '{home}', and dbt takes one per "
            f"model, so {label} cannot go to '{definition.path}'; drop the path"
        )
    if definition.path is None:
        notes.append(f"{label} placed in {home}, under model '{model}'")
    metric = definition.name if definition.kind == "metric" else None
    if replaced := ignored_keys(view.files[home].content, model, metric):
        notes.append(
            f"{label} replaces what model '{model}' already wrote with no "
            f"semantic_model enabled, which dbt ignored: {', '.join(replaced)}"
        )
    return _Target(home, definition, model)


def _refuse_unbuilt_model(
    definition: DefinitionEdit, model: str, view: DbtProjectView
) -> None:
    """Refuse a model that no file builds. dbt parses an entry for one with a
    warning and ignores what it holds.

    The view holds the project's own SQL. A Python file builds a model too, and so
    does an installed package, whose models dbt reads a project's entry for, unless
    the project's ``dbt_project.yml`` disables it (#2221). With a declared package
    not installed there is no telling, so nothing is refused here.
    """

    from .build import has_package_shortfall, missing_packages
    from .package_overrides import package_models

    try:
        model_file(view, model)
    except RequestError as exc:
        root = Path(view.root)
        project = view.files.get("dbt_project.yml")
        packaged = package_models(
            root, {model}, project.content if project is not None else None
        )
        if (
            _python_models(root, view.model_paths, {model})
            or any(found.enabled for found in packaged)
            or missing_packages(root)
            or has_package_shortfall(root)
        ):
            return
        label = f"{definition.kind} '{definition.name}'"
        if packaged:
            raise EditValidationError(
                f"{label}: model '{model}' comes from package "
                f"'{packaged[0].package}', and dbt_project.yml disables it, so dbt "
                "would ignore what its entry holds; enable the model first"
            ) from exc
        raise EditValidationError(f"{label}: {exc}") from exc


def _entry_homes(view: DbtProjectView, model: str) -> list[str]:
    """The file of each YAML entry the project writes for ``model``."""

    return [
        path
        for parsed, path in yaml_documents(view)
        for entry in _list(parsed.get("models"))
        if _names(entry, model)
    ]


def _one_entry(model: str, homes: Sequence[str], label: str) -> None:
    if len(homes) > 1:
        raise EditValidationError(
            f"model '{model}' has more than one YAML entry ({', '.join(homes)}), "
            f"which dbt refuses, so {label} has no one place to go"
        )


def _loaded(text: str) -> Any:
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        return None  # `_reject_unspannable` says where it breaks


def models_named(
    definitions: Sequence[DefinitionEdit], view: DbtProjectView
) -> set[str]:
    """The models whose own entries these definitions write to or remove from."""

    nested = project_definitions(view).nested
    named = {d.model for d in definitions if d.model is not None}
    for definition in definitions:
        places = nested.get((definition.kind, definition.name), ())
        named.update(place.model for place in places)
    return named


def _place_top_level(
    definition: DefinitionEdit, on_disk: SemanticDefinitions, notes: list[str]
) -> _Target:
    """A new definition's place in a top-level block, for one that names no model.

    Only files in the definition's own spelling are candidates, so a project that
    holds both is not a reason to ask, and neither is ever added to the other's.
    """

    label = f"{definition.kind} '{definition.name}'"
    latest = _is_latest_metric(definition.parsed)
    if latest and _is_simple(definition.parsed):
        raise EditValidationError(
            f"{label} aggregates a column, so in dbt's latest YAML spec it goes under "
            'its model: name that model beside the content, as {"kind": "metric", '
            '"model": "<model>", "content": ...}'
        )
    if definition.path is not None:
        return _Target(definition.path, definition)

    def files(own: bool, kind: str | None) -> set[str]:
        return {
            path
            for key, (path, body) in on_disk.definitions.items()
            if (key in on_disk.nested or _is_latest_metric(body)) is (latest is own)
            and kind in (None, key[0])
        }

    homes = files(True, definition.kind)
    where = "the project's only file that declares " + _KIND_PLURAL[definition.kind]
    if not homes:
        # No definition of this kind yet: the first one goes to the project's
        # only semantic file, if there is exactly one.
        homes = files(True, None)
        where = "the project's only semantic file"
    if len(homes) == 1:
        (home,) = homes
        notes.append(f"{label} placed in {home}, {where}")
        return _Target(home, definition)
    others = files(False, None)
    if not homes and others:
        raise EditValidationError(
            f"{', '.join(sorted(others))} is written in {_spec(not latest)}, and "
            f"{label} in {_spec(latest)}; {_author_in(not latest)}, or give it a path "
            "to another file" + _unreadable_note(on_disk.skipped)
        )
    raise EditValidationError(
        f"{label} is not in the project, so there is no file to rewrite: give it a "
        "path" + _unreadable_note(on_disk.skipped)
    )


def _list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _is_simple(entry: dict[str, Any]) -> bool:
    """dbt's latest spec defaults a metric's type to ``simple``."""

    return "agg" in entry or str(entry.get("type") or "simple").lower() == "simple"


def _spec(latest: bool) -> str:
    return "dbt's latest YAML spec" if latest else "the older spelling"


def _author_in(latest: bool) -> str:
    """How to send a definition a file of the other spelling can take."""

    if latest:
        return (
            "author it in that spec, with its `model` beside the content where it "
            "goes under one"
        )
    return "author it in that spelling"


def _write_nested(path: str, text: str, definition: DefinitionEdit, model: str) -> str:
    if definition.op is EditOp.DELETE:
        if definition.kind == "metric":
            return drop_metric(path, text, model, definition.name)
        return set_semantic_model(path, text, model, "", {})
    text = ensure_entry(path, text, model)
    write = put_metric if definition.kind == "metric" else set_semantic_model
    return write(path, text, model, definition.content, definition.parsed)


# How to change what one definition cannot: `define` would refuse the names the
# file already holds, and `update` a new one.
_WHOLE_FILE_EDIT = "a whole-file edit (`semantic plan --edits-file`)"


def _refuse_mixing(path: str, text: str, definition: DefinitionEdit) -> None:
    """Refuse to start one spelling in a file written wholly in the other.

    dbt reads a file holding both, so nothing downstream would stop it. A file
    that already holds both takes either, and a definition under a model goes
    where that model's entry is, whatever else the file holds.
    """

    if definition.op is EditOp.DELETE:
        return
    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError:
        return  # `_reject_unspannable` says where it breaks
    latest = _is_latest_metric(definition.parsed)
    held = _spellings(parsed)
    if not held or latest in held:
        return
    label = f"{definition.kind} '{definition.name}'"
    written = _list(parsed.get(_TOP_LEVEL_KEY[definition.kind]))
    if any(_names(entry, definition.name) for entry in written):
        raise EditValidationError(
            f"{label} is written in {_spec(not latest)} in {path}, and this "
            f"edit would rewrite it in {_spec(latest)}; {_author_in(not latest)}"
        )
    _refuse_other_spelling(path, label, latest)


def _refuse_other_spelling(path: str, label: str, latest: bool) -> None:
    raise EditValidationError(
        f"{path} is written in {_spec(not latest)}, and this edit would add "
        f"{label} to it in {_spec(latest)}; {_author_in(not latest)}, or give it "
        "a path to another file"
    )


def _names(entry: Any, name: str) -> bool:
    return isinstance(entry, dict) and entry.get("name") == name


def _reject_unspannable(path: str, text: str) -> None:
    """Refuse a file the line scanner cannot span without risking a wrong edit.

    Tabs, a second document, an anchor or alias, and a file that does not
    parse. Each refusal costs the caller a whole-file edit, which still works,
    so failing closed here is cheap; a mis-sliced definition would not be.
    """

    if "\t" in text:
        raise EditValidationError(
            f"{path}: the file indents with tabs, which YAML does not allow for "
            "structure and this editor will not guess at; use --edits-file"
        )
    if re.search(r"^---\s*$", text[1:], re.MULTILINE) or re.search(
        r"^\.\.\.\s*$", text, re.MULTILINE
    ):
        raise EditValidationError(
            f"{path}: the file holds more than one YAML document; a definition "
            "edit cannot tell which one to write into, use --edits-file"
        )
    # From the parse, not the text: `*active*` in a comment or a description is
    # emphasis, and refusing on it sent every such file to a whole-file edit.
    try:
        aliased = uses_anchors_or_aliases(text)
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        where = f" at line {mark.line + 1}" if mark is not None else ""
        raise EditValidationError(
            f"{path}: the file does not parse as YAML{where}, so the definition "
            "editor cannot tell where one definition ends; fix it, or use "
            "--edits-file"
        ) from None
    if aliased:
        raise EditValidationError(
            f"{path}: the file uses YAML anchors or aliases, whose expansion the "
            "definition editor does not track; use --edits-file"
        )


class _Block(NamedTuple):
    """Where a top-level sequence lives in the file, by line index."""

    start: int  # first line after the `key:` line
    end: int  # one past the block's last line
    indent: str  # the indent its `- ` items carry


def _find_block(path: str, lines: list[str], key: str) -> _Block | None:
    key_line = None
    for index, line in enumerate(lines):
        if re.match(rf"^{key}:\s*$", line):
            key_line = index
            break
        if re.match(rf"^{key}:\s*\[", line):
            raise EditValidationError(
                f"{path}: '{key}' is written as an inline (flow) sequence, which "
                "this editor will not rewrite; use --edits-file"
            )
    if key_line is None:
        return None

    # The block runs until the next top-level line. An item written at column 0
    # (`- name: x` directly under the key, an "indentless" sequence) is still
    # part of the block, not the next key.
    end = len(lines)
    for index in range(key_line + 1, len(lines)):
        line = lines[index]
        if line.strip() and not line[:1].isspace() and not line.startswith("- "):
            end = index
            break

    indent = None
    for index in range(key_line + 1, end):
        match = re.match(r"^(\s*)-\s", lines[index])
        if match:
            indent = match.group(1)
            break
    return _Block(key_line + 1, end, indent if indent is not None else "  ")


def _entry_spans(lines: list[str], block: _Block) -> list[tuple[str | None, int, int]]:
    """Each item in the block as ``(name, start, end)`` line indices.

    An entry ends at its last line of content, so the blank lines and comments
    that separate it from the next item stay where the author put them: those
    usually head the *following* definition, and moving them would relocate a
    section banner every time a neighbour is edited.
    """

    starts = [
        index
        for index in range(block.start, block.end)
        if lines[index].startswith(f"{block.indent}- ")
    ]
    spans: list[tuple[str | None, int, int]] = []
    for position, start in enumerate(starts):
        limit = starts[position + 1] if position + 1 < len(starts) else block.end
        end = start
        for index in range(start, limit):
            line = lines[index]
            if not line.strip():
                continue
            if line.lstrip().startswith("#") and not _inside_entry(line, block.indent):
                # A comment at the item's own indent is a banner for what comes
                # next (`# ---- metrics ----`), so it stays put when the entry
                # above it is rewritten. One indented deeper annotates a field of
                # this entry, and leaving it behind would strand a note about a
                # line that no longer exists.
                continue
            end = index + 1
        item = "".join(lines[start:end])
        try:
            parsed = yaml.safe_load(item)
        except yaml.YAMLError:
            parsed = None
        name = None
        if isinstance(parsed, list) and parsed and isinstance(parsed[0], dict):
            name = parsed[0].get("name")
        spans.append((name, start, end))
    return spans


def _inside_entry(line: str, item_indent: str) -> bool:
    """Is this comment line part of the entry above it, or a banner below it?

    Depth decides. A comment written at the item's own indent sits between two
    definitions and belongs to neither; anything deeper is inside the mapping.
    """

    return len(line) - len(line.lstrip()) > len(item_indent)


def _as_item(content: str, indent: str) -> str:
    body = content.rstrip("\n").split("\n")
    rendered = [f"{indent}- {body[0].rstrip()}\n"]
    rendered += [
        f"{indent}  {line.rstrip()}\n" if line.strip() else "\n" for line in body[1:]
    ]
    return "".join(rendered)


def _splice_entry(path: str, text: str, definition: DefinitionEdit) -> str:
    _reject_unspannable(path, text)
    key = _TOP_LEVEL_KEY[definition.kind]
    lines = text.splitlines(keepends=True)
    block = _find_block(path, lines, key)

    if block is None:
        # No block for this kind yet. Append one, keeping a blank line between
        # it and whatever the file already holds.
        prefix = text if text.endswith("\n") or not text else text + "\n"
        if not prefix:
            prefix = "version: 2\n"
        separator = "" if prefix.endswith("\n\n") else "\n"
        return f"{prefix}{separator}{key}:\n{_as_item(definition.content, '  ')}"

    item = _as_item(definition.content, block.indent)
    for name, start, end in _entry_spans(lines, block):
        if name == definition.name:
            return "".join(lines[:start]) + item + "".join(lines[end:])

    # New definition in an existing block: after the last item's content, so it
    # lands inside the block rather than after any trailing comment.
    spans = _entry_spans(lines, block)
    insert_at = spans[-1][2] if spans else block.start
    tail = "".join(lines[insert_at:])
    head = "".join(lines[:insert_at])
    # A file that does not end in a newline would otherwise fuse with the item.
    if head and not head.endswith("\n"):
        head += "\n"
    return f"{head}\n{item}{tail}"


def _remove_entry(path: str, text: str, definition: DefinitionEdit) -> str:
    """Take one definition out of the file that declares it, and nothing else.

    The inverse of :func:`_splice_entry` in effect only. An entry's own lines go;
    the blank lines and comments around it stay where the author put them, on the
    reasoning :func:`_entry_spans` documents, since a banner heading the next
    definition is not this one's to move. What does go with the last item in a
    block is the block's own ``key:`` line and anything between the two, because
    a ``metrics:`` with nothing under it is not how a file with no metrics reads,
    and a banner inside an empty block heads nothing.
    """

    _reject_unspannable(path, text)
    key = _TOP_LEVEL_KEY[definition.kind]
    lines = text.splitlines(keepends=True)
    block = _find_block(path, lines, key)
    spans = _entry_spans(lines, block) if block is not None else []
    target = next((span for span in spans if span[0] == definition.name), None)
    if block is None or target is None:
        # `project_definitions` said this file declares the name, so not finding
        # it here means the layout says it in a way this scanner cannot address.
        raise EditValidationError(
            f"{path}: {definition.kind} '{definition.name}' is not written there as "
            "a sequence item this editor can lift out; use --edits-file for it"
        )
    _name, start, end = target
    if len(spans) > 1:
        return "".join(lines[:start]) + "".join(lines[end:])
    return "".join(lines[: block.start - 1]) + "".join(lines[end:])


def declares_semantics(text: str) -> bool:
    """Whether this document still declares a semantic model or a metric, in
    either of dbt's spellings.

    A YAML error answers ``True``: what to do about an unparseable result is
    :func:`_verify_splice`'s to report, and it says so more precisely.
    """

    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError:
        return True
    return isinstance(parsed, dict) and bool(
        parsed.get("semantic_models")
        or parsed.get("metrics")
        or latest_spec_entries(parsed)
    )


def _verify_splice(path: str, text: str, definitions: Sequence[DefinitionEdit]) -> None:
    """The result must parse, and each definition must be exactly what was sent,
    or, for a removal, gone.

    Cheap insurance against the line scanner landing a definition in the wrong
    item or the wrong block: the comparison is against the caller's own parsed
    body, so a splice that reads as valid YAML but says something else cannot be
    stored.
    """

    try:
        parsed = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise EditValidationError(
            f"{path}: writing these definitions produced invalid YAML ({exc}); "
            "use --edits-file for this file"
        ) from exc
    if not isinstance(parsed, dict):
        raise EditValidationError(
            f"{path}: writing these definitions produced a document that is not a "
            "mapping; use --edits-file for this file"
        )
    for definition in definitions:
        key = _TOP_LEVEL_KEY[definition.kind]
        landed = [
            entry
            for entry in parsed.get(key) or []
            if isinstance(entry, dict) and entry.get("name") == definition.name
        ]
        if definition.op is EditOp.DELETE:
            if landed:
                raise EditValidationError(
                    f"{path}: {definition.kind} '{definition.name}' is still in this "
                    "file after the removal; use --edits-file for it"
                )
            continue
        if len(landed) != 1 or landed[0] != definition.parsed:
            raise EditValidationError(
                f"{path}: {definition.kind} '{definition.name}' did not write "
                "cleanly into this file's layout; use --edits-file for it"
            )
