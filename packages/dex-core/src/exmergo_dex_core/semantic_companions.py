"""Companion files: Dex's annotations beside a layer that has no metadata key (#2055).

A Databricks Metric View and a Snowflake Semantic View refuse any key their
specification does not list, so a metric's declared limit cannot sit on the
metric. It sits beside the view instead: ``metric_views/orders.yaml`` may have
``metric_views/orders.dex.yaml``, a
:class:`~.metric_annotations.CompanionDocument` keyed by the names ``explore
semantic list`` gives the view's metrics.

It is found by name beside each configured file, never configured: a limit belongs
to one metric of one view, not to the repository's settings. No vendor tool reads
it, and Dex deploys neither file. A document that cannot be read, or an entry
naming no metric of its view, is a note and a ``problem``, never silence.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path, PurePosixPath

import yaml
from pydantic import ValidationError

from .metric_annotations import (
    AnnotatedMetric,
    AnnotationKind,
    AnnotationSource,
    CompanionDocument,
    problem_text,
    read_annotations,
)
from .native_yaml import MAX_EXPANDED_VALUES, StrictLoader, expansion, read_strict_yaml
from .semantic_catalog import SemanticCatalogView

__all__ = [
    "Companions",
    "companion_of",
    "is_companion",
    "load_companions",
    "pruned",
    "read_companions",
    "refuse_companions",
    "updated_metrics",
    "without_companions",
]

INFIX = ".dex"


class _Loader(StrictLoader):
    document = "companion file"


def companion_of(name: str) -> str:
    """The companion's path for a configured view file: ``orders.dex.yaml``."""

    path = PurePosixPath(name)
    return str(path.with_name(f"{path.stem}{INFIX}{path.suffix}"))


def is_companion(name: str) -> bool:
    """Whether ``name`` is spelled as a companion file."""

    return PurePosixPath(name).stem.lower().endswith(INFIX)


def without_companions(names: Iterable[str]) -> list[str]:
    """``names`` less the companion of any other name in it: the view files alone,
    for a caller that reads every document as a view."""

    listed = list(names)
    companions = {companion_of(name) for name in listed}
    return [name for name in listed if name not in companions]


@dataclass
class Companions:
    """What the companion files of one layer say, by metric name (lowered)."""

    metrics: dict[str, AnnotatedMetric] = field(default_factory=dict)
    #: One line per thing that could not be read or matched, naming its file.
    problems: list[str] = field(default_factory=list)

    def annotate(self, view: SemanticCatalogView) -> SemanticCatalogView:
        """``view`` with each metric's annotations, and the problems as notes."""

        if not self.metrics and not self.problems:
            return view
        return replace(
            view,
            metrics=[
                replace(metric, annotations=found)
                if (found := self.metrics.get(metric.name.lower())) is not None
                else metric
                for metric in view.metrics
            ],
            notes=[*view.notes, *self.problems],
        )


def _document(path: str, text: str) -> tuple[dict[str, AnnotatedMetric], str | None]:
    """One companion's entries by metric name, or why it could not be read."""

    try:
        raw = read_strict_yaml(text, _Loader)
    except yaml.YAMLError as exc:
        return {}, f"not valid YAML: {exc}"
    size = expansion(raw)
    if size is None or size > MAX_EXPANDED_VALUES:
        return {}, "its YAML aliases never end or expand too far; write the values out"
    if raw is None:
        return {}, None
    source = AnnotationSource(kind=AnnotationKind.COMPANION_FILE, path=path)
    metrics = raw.get("metrics") if isinstance(raw, Mapping) else None
    if not isinstance(raw, Mapping) or (
        metrics is not None and not isinstance(metrics, Mapping)
    ):
        return {}, "it has to be `version: 1` and `metrics:`, keyed by metric name"
    # The frame first, without the entries, so one malformed limit is that
    # metric's problem and the file's other limits still read.
    try:
        CompanionDocument.model_validate({**raw, "metrics": {}})
    except ValidationError as exc:
        return {}, problem_text(exc)
    found: dict[str, AnnotatedMetric] = {}
    for name, block in (metrics or {}).items():
        unknown = sorted(set(block) - {"limit"}) if isinstance(block, Mapping) else []
        read = read_annotations(block, source)
        if unknown or read is None:
            read = AnnotatedMetric(
                source=source,
                problem=f"{unknown[0]}: Extra inputs are not permitted"
                if unknown
                else "it states no `limit`",
            )
        found[name] = read
    return found, None


def read_companions(
    texts: Mapping[str, str], metrics_by_file: Mapping[str, Iterable[str]]
) -> Companions:
    """Judge companion texts, keyed by path, against each view file's metrics."""

    out = Companions()
    for file, names in metrics_by_file.items():
        path = companion_of(file)
        if path not in texts:
            continue
        entries, problem = _document(path, texts[path])
        if problem is not None:
            out.problems.append(f"{path}: {problem}, so none of its limits were read")
            continue
        known = {name.lower() for name in names}
        for name, annotated in entries.items():
            if name.lower() not in known:
                out.problems.append(
                    f"{path}: '{name}' is no metric of {file}, so its limit holds "
                    "nothing. Name it as `explore semantic list` does, or remove it"
                )
                continue
            if name.lower() in out.metrics:
                out.problems.append(f"{path}: '{name}' is annotated twice")
                continue
            if annotated.problem is not None:
                out.problems.append(f"{path}: metric '{name}': {annotated.problem}")
            out.metrics[name.lower()] = annotated
    return out


def load_companions(
    repo_root: Path | str, metrics_by_file: Mapping[str, Iterable[str]]
) -> Companions:
    """The companions on disk beside each view file, confined to the repository."""

    root = Path(repo_root).resolve()
    texts: dict[str, str] = {}
    refused: list[str] = []
    for file in metrics_by_file:
        path = companion_of(file)
        target = (root / path).resolve()
        if not target.is_file():
            continue
        if not target.is_relative_to(root):
            refused.append(f"{path}: resolves outside the repository, so not read")
            continue
        try:
            texts[path] = target.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            refused.append(f"{path}: could not be read ({type(exc).__name__})")
    out = read_companions(texts, metrics_by_file)
    out.problems[:0] = refused
    return out


def refuse_companions(
    texts: Mapping[str, str], metrics_by_file: Mapping[str, Iterable[str]]
) -> None:
    """Raise ``ValueError`` where a plan would leave a companion with a problem."""

    problems: Sequence[str] = read_companions(texts, metrics_by_file).problems
    if problems:
        raise ValueError(
            "the companion files this plan would leave are invalid, so nothing was "
            "stored or written:\n  " + "\n  ".join(problems)
        )


def updated_metrics(
    before: Mapping[str, str],
    after: Mapping[str, str],
    metrics_by_file: Mapping[str, Iterable[str]],
) -> list[str]:
    """The metrics whose annotations differ between two states of the companions."""

    old = read_companions(before, metrics_by_file).metrics
    new = read_companions(after, metrics_by_file).metrics
    spelled = {n.lower(): n for names in metrics_by_file.values() for n in names}
    return sorted(
        spelled[name]
        for name in {*old, *new}
        if (old[name].data() if name in old else None)
        != (new[name].data() if name in new else None)
    )


def pruned(text: str, names: Iterable[str]) -> str | None:
    """``text`` less the entries of ``names``, every other line as authored, or
    None where an entry is there and cannot be cut line by line (flow style)."""

    gone = {name.lower() for name in names}
    try:
        root = yaml.compose(text, Loader=_Loader)
    except yaml.YAMLError:
        return None
    if not isinstance(root, yaml.MappingNode):
        return text
    metrics = next((v for k, v in root.value if k.value == "metrics"), None)
    if not isinstance(metrics, yaml.MappingNode):
        return text
    matched = [(k, v) for k, v in metrics.value if str(k.value).lower() in gone]
    if not matched:
        return text
    if metrics.flow_style:
        return None
    lines = text.splitlines(keepends=True)
    if len(matched) == len(metrics.value):
        first, last = metrics.value[0][0], metrics.value[-1][1]
        indent = " " * first.start_mark.column
        kept = [*lines[: first.start_mark.line], *lines[_end(last) :]]
        # An emptied mapping has to stay one, or `metrics:` would read as null.
        kept.insert(first.start_mark.line, f"{indent}{{}}\n")
        return "".join(kept)
    drop: set[int] = set()
    for key, value in matched:
        drop.update(range(key.start_mark.line, _end(value)))
    return "".join(line for index, line in enumerate(lines) if index not in drop)


def _end(node: yaml.Node) -> int:
    """The first line after ``node``'s own last one.

    YAML ends a block collection where the next token starts, past any comment
    between them, so its last line is its last child's."""

    if isinstance(node, yaml.CollectionNode) and not node.flow_style and node.value:
        last = node.value[-1]
        return _end(last[1] if isinstance(last, tuple) else last)
    mark = node.end_mark
    return mark.line if mark.column == 0 else mark.line + 1
