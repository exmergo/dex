# Querying the semantic layer (`explore semantic`)

Start with [Use a semantic layer](https://docs.exmergo.com/dex/guides/semantic-layer) for the workflow.
This reference covers catalog fields, backend configuration, and query support.

dex can author a semantic layer (`transform` / `semantic define|update` for dbt,
`semantic ossie define|update` for native Apache Ossie documents, `semantic slayer
define|update` for SLayer model files, `semantic cube define|update` for Cube
model files) and detect drift
in it (`maintain semantic`). `explore semantic` is the third piece: it *queries*
the layer, so an agent can discover metrics and, where the layer defines a
runtime, run governed metric queries. The catalog covers local dbt projects,
hosted dbt Cloud deployments, and native Apache Ossie, SLayer, and Cube files.
Query capabilities differ by backend; the sections below explain those limits.

## The three commands

Every result and catalog names which layer answered on all four: `backend` (the
released one-value spelling), plus `vendor`, `deployment`, and `execution`.

- `explore semantic list` returns the layer's objects in one shape from either
  backend: semantic models, metrics, dimensions, entities, and measures. This is
  the discovery surface an agent reads to decide what to query, and the schema
  section below is the field-by-field contract. Every label and description is the
  dbt project's own words, so an undocumented project returns identifiers and
  types alone; an unset field is omitted from the payload rather than returned as
  a null. `--metric <m>` narrows the catalog to those metrics and what they reach,
  which is the whole layer's worth of context down to the part a caller came for,
  and `--for-dimension <d>` asks the reverse question, "what can I slice by this".
- `explore semantic values <dimension> [--metric <m>]` returns one dimension's
  value domain: what a filter on it may be filtered to. It takes exactly one
  dimension, accepts a grain suffix (`user__created_at__month`), and is the only
  dex command that can answer this on a hosted layer at all.
- `explore semantic query` runs a metric query and returns a capped, row-major
  result, the same envelope shape as `explore query`. It takes a metric
  positionally after the explicit `query` mode, keeps `--metric <m>` as a
  repeatable backwards-compatible spelling, and optionally takes
  `--group-by <entity__dim>` (repeatable),
  `--where "<jinja>"`, `--order-by <c>`, `--grain <g>`, and `--limit N`.

The query grammar is identical across backends: entity-qualified group-by tokens
(`user__pricing_tier`, `metric_time`), the answering layer's own filter dialect in
`--where` (dbt's is a Jinja call,
`{{ Dimension('session__is_deleted') }} = false`), and a `--grain` that applies to
`metric_time`. A grain is checked against the grains the layer reports for the
metrics being queried, not against a list dex keeps, so a refusal names what that
metric actually offers and a granularity the project defined for itself is a grain
like any other. Positional metrics and the `--metric`, `--group-by`, and
`--order-by` flags each accept comma-separated lists. The flags may also repeat,
and the two forms mix freely: `--group-by a,b` and
`--group-by a --group-by b` are the same query. `--where` never splits, because a
filter clause carries commas of its own.

A SLayer layer keeps the same flags and spells its tokens the way SLayer does: a
metric is `orders.revenue`, a group-by token is `orders.status`, `--where` is
SLayer's own filter syntax (`status = 'paid'`), and `--grain` buckets the model's
default time dimension. What that changes is under
[Governed `query` and `values`](#governed-query-and-values).

## What `list` returns

A semantic layer is a graph, not three lists of names: semantic models each sit on
one physical relation and own the entities they join on, the dimensions they can be
sliced by, and the measures their metrics are built from, and a metric is composed
out of those measures and may span several models. The catalog carries that graph
as flat lists with provenance on every element, rather than nesting elements inside
their model, because a flat lookup is what the PII gate and every consumer already
do and it is also the shape a non-dbt format can satisfy.

Five scalars lead the payload, so a caller reading a truncated result sees them
first:

| field | meaning |
|---|---|
| `backend`, `vendor`, `deployment`, `execution` | which layer answered, on the axes described below |
| `dimension_scope` | what one `dimensions` row is: `declarations` or `queryable_paths` |
| `unavailable` | fields this backend structurally cannot supply, per element kind |
| `scoped_to` | present only when `--metric` narrowed the catalog, naming the metrics |

Then the five lists. Every field below is optional except `name` and `type`, and an
unset one is absent rather than null:

| list | fields |
|---|---|
| `semantic_models` | `name`, `label`, `description`, `model_ref` (the transformation-layer model it sits on), `agg_time_dimension` (the model's default time dimension), `primary_entity`, `relation` (the physical relation underneath) |
| `metrics` | `name`, `type`, `label`, `description`, `dimensions` (the tokens it can be grouped by), `semantic_models`, `input_measures` (resolved through any ratio or derived chain), `composition`, `filter`, `time_axis` (what a time grouping resolves to), `queryable_granularities`, `vendor_params` |
| `dimensions` | `name` (the token a query groups by), `type`, `label`, `description`, `definition` (the bare dimension name), `semantic_model`, `queryable_granularities`, `column` |
| `entities` | `name`, `type` (**derived**, see below), `label`, `description`, `roles` |
| `measures` | `name`, `agg`, `expr`, `agg_time_dimension`, `label`, `description`, `semantic_model`, `column` |

`composition` is what a metric is built out of, in portable terms: `measure`,
`numerator`, `denominator`, `expr`, `input_metrics`. It is sparse, and an absent key
means this metric type has no such part rather than that the value is unknown. A
ratio metric therefore arrives with both of its sides, which is what decides
whether a group-by is valid on both and whether the ratio is additive.

`time_axis` is what `metric_time` resolves to for this metric, and it is the field
to read before trusting a time series. `metric_time` is not a dimension of the
layer: it resolves per metric to that metric's measures' own aggregation time
dimension, so on a layer of a dozen semantic models one token stands for a dozen
different physical columns. **More than one entry means the metric's measures
disagree**, which happens whenever a ratio's two sides sit in different models: part
of the number is then bucketed by one timestamp and the rest by another, invisibly,
in a result that looks like any other. The disagreement is reported rather than
resolved, because picking one column would be right about half the number, and the
catalog carries a note naming the metrics it affects.

`queryable_granularities` is the grains a time grouping may ask for, per metric and
per dimension, in the layer's own vocabulary. An **empty list is an answer**: a
categorical dimension has no grain, which is what stops an agent asking one for a
month. An absent field means the backend could not say, which is a different
statement.

`vendor_params` is the boundary of that portability, declared rather than blurred.
MetricFlow's cumulative `window`, its `grain_to_date` and its `period_agg` where the
project states one, a derived metric's per-input `offset_windows` and `offset_to_grain`, and `requires_metric_time` (a metric that accumulates along a
time axis cannot be queried without one) are real and only mean something under
this vendor's semantics, so they travel under one key instead of being promoted
into the shared shape. `requires_metric_time` is written only when true, so an
absent key is a false.

`roles` is one entry per `(entity, semantic model)` declaration, each carrying
`semantic_model`, `type`, `expr`, `role`, `description`, `column`. That is the unit the layer
declares, and it is why an entity cannot be reduced to a single record: an entity is
`primary` in the one model that keys it and `foreign` in every model that joins to
it, `expr` is the physical join key and differs per model for the same entity, and
each declaration is where a project documents that model's own join, including a
nullable key. `column` is that key resolved to a plain column, which is what makes a
declared entity a drawable join. The top-level `type` is kept and is **derived**:
primary wherever any declaration is primary. Read `roles` for the join graph; read
`type` for a summary.

An entity's `description` is the exception: a dbt project cannot author one.
dbt-semantic-interfaces' `entity_schema` has no `description` property and sets
`additionalProperties: false`, so a `description:` key under an entity is refused at
parse time. On `--local` the field is therefore structurally absent, not merely
unset: the shape above lists it because the model type carries it and other
backends can supply it, not because a dbt project can fill it.

### The physical link

A semantic layer describes a warehouse the rest of `explore` also describes, and
the catalog carries the join between the two views.

**The relation is on the semantic model. The column is on the element.** A
dimension, an entity declaration and a measure each carry `column`, the physical
column behind them, and each already names its `semantic_model`; that model
carries `relation`. So the address of any element is its column plus its model's
relation, and a relation appears once per model rather than once per element,
which is what keeps the link from dominating a catalog whose byte budget is still
open work.

Which relation backs a metric is therefore two hops, and deliberately so: a
metric names its `semantic_models`, and each of those names its `relation`. A
metric spanning several models has several, which is a fact worth seeing rather
than a value to pick one from.

**A computed expression carries no column.** A measure defined as
`gross - discounts`, or a dimension defined as `base_rate * 2`, has no single
column to name, so `column` is absent rather than guessed. That is not tidiness:
the PII request-gate resolves a dimension to a column and reads that column's
profiled evidence, so a column guessed out of an expression makes the gate screen
the wrong column and report the verdict as evidence-backed. `column` is absent for
the same reason on a dimension row that no single declaration explains: a path
reached through two joins, or `metric_time`, which is one token over as many
columns as the layer has time dimensions.

**A measure's `column` can differ between the backends, and the reason is real.**
`--local` reads the expression the project's author wrote, so a `count` measure on
a plain column carries that column. The hosted API returns the expression dbt
compiled, which for the same measure is a `CASE WHEN ... IS NOT NULL THEN 1 ELSE 0
END`, and that has no single column. Both answers are correct about what they read;
neither backend is guessing. Dimensions and entity declarations do not diverge this
way, because their expressions are passed through rather than compiled.

The link runs in the other direction too. `explore map --use-project` marks each
object with the semantic models that sit on it (`semantic_models` on a map
object), and folds the layer's declared entity graph into the map's join edges;
see [the command contract](command-contract.md). Both are opt-in, because
exploration starts bare.

### Two things backends legitimately disagree about

Both are stated in the payload rather than left to be inferred, because a caller
that cannot tell a structural absence from an undeclared field will read the first
as the second.

**`dimension_scope`.** `queryable_paths` means one row per token a query may group
by, join-resolved, so a dimension reached through a join appears once per path that
reaches it. `declarations` means one row per dimension the project declares,
entity-qualified single-hop, which names fewer tokens than a query can actually
use. `--api` is always the first. `--local` is the first too where the join graph
could be resolved, and the second where it could not, which is an install without
the `[semantic]` extra or a compiled manifest that extra's resolver will not read;
that read also carries a note naming the fix. Neither scope is wrong, and the
difference is in the payload because a caller comparing counts across backends
needs to know which it is holding. `definition` plus `semantic_model` is what lets
it see that several paths reach one declaration.

**`unavailable`.** The hosted `SemanticModel` GraphQL type carries only a name, its
`Entity` type has no `label` at all, and its `Measure` type carries no words, so a
hosted catalog declares those gaps per element kind. `relation` is in that list,
which makes the physical link the sharpest asymmetry between the two dbt backends: the
hosted API returns `expr` on dimensions, entities and measures, so a hosted catalog
names the column behind every element and cannot say which table that column is in.
Read `--local` for the relations. A hosted catalog is also reached metric by metric,
so a measure, entity declaration or semantic model that no metric draws on is absent
from it; that one is a note, because it is a property of the layer's shape rather
than a field that cannot exist.

### What Dex adds to a metric

`annotations` on a metric is a fact Dex carries beside the definition and no vendor
defines. Today it is one: the declared `limit` that `maintain verify` holds the
metric's live value to. `source.kind` says where it is written: `native_metadata`
for the metric's own (`config.meta.dex`, `meta.dex` or `ai_context.dex`), or
`companion_file` with its `path`, for Databricks and Snowflake, whose formats have
no metadata key. A malformed one carries `problem` instead. The key is absent where
nothing is declared, and on a catalog read from a deployment rather than the
repository. [How to write one](../skills/transform/references/declarations.md#a-limit-on-a-metric).

### Scoping a large layer

`explore semantic list --metric <m>` keeps the named metrics and everything
reachable from them: the measures they read, the semantic models those live in, the
dimensions they can be grouped by, and the entities declared in any surviving
model. It costs no extra round trip and no warehouse query, the shape is unchanged,
and `scoped_to` names the metrics so a subset is never mistaken for the layer. An
entity keeps **all** of its declarations even where the scope dropped the model
they name, because pruning them would turn a primary entity into a foreign one,
which is a false statement about the layer rather than a smaller one. A metric name
the layer does not have is refused by name rather than returning an empty catalog.

### The reverse lookup

`explore semantic list --for-dimension <d>` (repeatable, comma-separated) answers
the question the catalog does not: not "what can this metric be grouped by" but "I
want to slice by pricing tier, what can I slice". It resolves to the metrics
groupable by **all** the named tokens and then narrows the catalog exactly as
`--metric` does, so what comes back is a catalog rather than a list of names. The
two compose, and a named metric that cannot be grouped that way is dropped with a
note naming it rather than silently.

The intersection rather than the union, because metrics that share a group-by are
the ones that can go on one chart against one axis, which is what the question is
usually for.

It is an **inversion of the `dimensions` list each metric already carries**, not a
second call to the layer. That is worth stating because the dbt Cloud API has a
field for this (`metricsForDimensions`) and dex does not use it: the field answers
the empty list both for a name the layer does not have and for a real dimension no
metric shares, so a typo would come back indistinguishable from a fact about the
layer, and it does not accept a metric's own time token at all. Inverting the
catalog closes both, refuses an unknown token by name, and gives the same answer on
either backend. On the layer this was measured against, the inversion reproduced
that field exactly on every case tried.

A token reached only through a join is in the list only when the read resolved the
join graph, so on `--local` without the `[semantic]` extra `--for-dimension` can
refuse a token `--api` accepts; `dimension_scope` is what says which read you have.

Nothing in `list` costs a warehouse query on either backend: one GraphQL round trip
hosted, one compiled-artifact read locally.

### Searching for a word rather than a name

`explore semantic list --search <term>` (repeatable, comma-separated) is for the
caller who knows a word and not a name. It matches case-insensitively against every
element's name and against the project's own label and description, and against a
metric's groupable tokens, so a search finds a dimension by what it is called and a
metric by what its author wrote about it.

A search resolves to metrics and then narrows the catalog exactly as `--metric`
does, so what comes back is a catalog whichever way you asked. An element other
than a metric is matched for the metrics that reach it: a dimension through the
groupable list, a measure through the metrics that read it, a semantic model
through the metrics built on it, and an entity through every model that declares
it. That last one is wide on purpose, because an entity is the layer's join hub and
a search for one is a search for what can be sliced by it. A measure deliberately
does not widen to its own model: "in the same model as" is not "made of".

A layer with no metrics has none to resolve to, and it is the layer an author
searches before writing the first one. There a search returns the measures and
dimensions that matched with the semantic models that declare them, and a matched
semantic model or entity brings everything its models declare. A note says that
the read returned no metrics. Once the layer has a metric, a term matching only
an element no metric reads returns an empty catalog; list without `--search` to
find it.

**The union across terms, not the intersection**, which is the opposite of
`--for-dimension`. Two terms are two searches, and a caller writing `--search
revenue,session` is widening.

A term that matches nothing is named in a note rather than refusing the command.
That is where it differs from a misspelled metric name: a substring that matches
nothing is an honest answer about the layer's words, so a search for three terms
where one was a typo still answers for the other two, and the note says which one
was empty. `searched_for` names the terms in the payload, so a searched catalog is
never mistaken for the layer.

### Finding what has no documentation

`explore semantic list --undocumented` lists only the elements with no label or no
description, which is the worklist for a documentation pass. It is applied after the
other three flags, so `--metric revenue --undocumented` is what is missing around one
metric. `documentation` counts, per kind, the `total` and how many have each field:

```json
"documentation": {
  "metrics": {"total": 27, "label": 27, "description": 25},
  "dimensions": {"total": 44, "label": 40, "description": 38, "not_counted": 1},
  "entities": {"total": 11, "description": 9, "unavailable": ["label"]}
}
```

A field the backend cannot supply is named in `unavailable` and never reported as
missing. So is a label the backend fills in where the project wrote none, as the
dataset name in Ossie or the title Cube Cloud derives from a name. A dimension that several join paths reach counts once. A row that names no
semantic model, such as `metric_time`, has no words of its own to write, so it is
`not_counted`.

### How the flags combine

`--search` is applied **after** `--metric` and `--for-dimension`, so `--metric x --search y`
reads as "within x, the parts about y". The search is over the catalog already in
hand rather than a second call, so it costs nothing. dex does not pass it to the dbt
Cloud API's own `search` argument, which sits on each root field separately: a
hosted search would filter the metrics list and leave the dimensions nested under
each metric unfiltered, which is a different answer from the local one for the same
command. The whole catalog arrives in one round trip either way, so nothing is saved
by filtering server-side, and it is the envelope that the budget is about.

### The payload budget

The catalog is capped, every cut is counted in `elided` and named in a note, and
`--full` lifts the caps.

| cap | default | subject |
|---|---|---|
| semantic models | 50 | `semantic_models` |
| metrics | 60 | `metrics` |
| dimension rows | 150 | `dimensions` |
| entities | 50 | `entities` |
| measures | 60 | `measures` |
| groupable tokens per metric | 40 | `metrics[].dimensions` |

The last one is the only cap on a repeating block, and it is where the bytes
actually are on a wide layer: a join-resolved dimension list is carried once per
metric.

**The defaults are set so an ordinary layer comes back whole.** They were
calibrated against a layer of a dozen semantic models, a few dozen metrics and a
hundred-odd groupable paths, which is emitted uncut, so a cap only bites a layer
that was already too large to read in one payload. A consumer that silently loses
catalog entries is a worse outcome than a large payload, and the narrowing flags
above are the better answer in either case, because they decide *which* part comes
back rather than letting a cap decide.

`elided` is **always present, zeros included**. That is the point of it: a zeroed
`elided` and no cap notes together are the positive statement "this is the whole
layer", which a caller cannot get from a missing key. The one exception is
`elided_dimension_count` on a metric, which is absent where nothing was cut,
because that field repeats once per metric and the layer-wide
`elided.dimensions_per_metric` total is what makes its absence readable.

A capped catalog breaks referential integrity by design, and says so: a metric can
name a measure or a groupable token the payload no longer describes. The notes name
that consequence per cut rather than leaving it to be discovered.

A library caller reading `list_definitions()` off a backend gets the layer uncapped.
The budget is applied at the command layer, so only the surface that has to fit in
an agent's context pays it, and `SemanticCatalog.capped()` takes each cap as an
argument for a host that wants to budget its own.

## What `values` returns

`explore semantic values <dimension>` returns the distinct values of one semantic
dimension, capped and columnar like every other value-carrying result. It exists
because naming a value is the precondition for writing a filter and nothing else in
dex could reach one: `explore profile` cannot see a semantic dimension, and on a
hosted layer there is no SQL path at all, since dbt Cloud is not a connector.

The payload leads with what was asked:

| field | meaning |
|---|---|
| `dimension` | the token that was asked for, grain suffix included |
| `scoped_to` | the metrics the values were reached through, empty when none were needed |
| `columns`, `types`, `cells`, `row_count`, `truncated` | the domain, capped like `explore query` |
| `backend`, `vendor`, `deployment`, `execution` | which layer answered |
| `query_id` | dbt Cloud's handle for the executed query, hosted only |

**The dimension is resolved before it is asked for.** Both backends look the token
up in the layer's own catalog first, so a misspelling is refused by name (and the
refusal says the token is entity-qualified, which is the likelier mistake), and an
unknown metric passed to `--metric` is refused as a metric rather than surfacing as
a resolution error about the dimension. A trailing grain is split off for that
lookup and put back for the query, against the grains the layer reports rather than
a list dex keeps, so a granularity a project defined for itself works like any
other.

**`scoped_to` changes what the answer means, which is why it is a field and not a
note.** A dimension of one semantic model is answerable on its own: the layer reads
the distinct values of that one relation, and `scoped_to` is empty. A dimension
reached through a join is not answerable that way at all. There is no measure to
join from, so MetricFlow refuses the distinct-values query and dbt Cloud refuses the
same request for the same reason, and the only rendering that exists is one scoped
to a metric that reaches it. That rendering answers a slightly narrower question,
the values present for that metric rather than the domain of the column.

So dex renders the cheap form first and escalates once, to the first metric that
reaches the dimension in name order. Rendering costs nothing on either backend
(nothing is priced until the handshake, and dbt Cloud charges nothing to refuse a
request), so the second attempt is free. The metric it settled on is in `scoped_to`
and named in a note along with the alternatives and the `--metric` flag that
overrides the choice, because the narrowing must never be silent.

**PII is screened harder here than on a metric query**, because the result *is*
the values rather than aggregates a dimension slices, so a flagged dimension
refuses the command instead of being dropped from the grouping. That rule and
the two durable ways to clear a dimension are in
[`pii-policy.md`](pii-policy.md). The evidence is the same
on each backend as it is for a query: the `.dex/` cache's flag on the resolved
physical column locally, the layer's own `config.meta` hosted, fetched one metric at
a time and unioned across every metric that reaches the dimension, with the name
heuristic as the fail-closed floor and disclosed on the result when it was all that
ran.

**The cardinality reported is what came back.** Neither backend's primitive takes a
limit, and an exact distinct count costs a second scan of the same table on every
connector, so dex does not report a number it would have to bill for. A
high-cardinality dimension comes back cut at `query.max_rows` with `truncated` true
and a note saying so, which is the same capping every other columnar result takes.

Cost follows the backend, unchanged: `--local` renders the SQL and runs it through
the full handshake (and needs the `[semantic]` extra, unlike `list`), `--api` is
executed by dbt Cloud and carries the cost-guard-unavailable warning on every
result.

## Choosing a backend (ambient, like a connector)

The backend is not a per-command mode you must remember; it resolves the way the
warehouse connector does. The default is `.dex/config.yml`:

```yaml
semantic:
  vendor: dbt             # which semantic-layer format answers
  deployment: local       # or dbt_cloud (dbt), cube_cloud (cube), snowflake_account (snowflake),
                          # databricks_workspace (databricks)
  host: <account>.semantic-layer.<region>.dbt.com   # hosted only, not secret
  environment_id: "70506183145969"                  # hosted only, not secret
```

Two configured axes, and one that is derived:

| axis | values | what it decides | set how |
|---|---|---|---|
| `vendor` | `dbt`, `ossie`, `slayer`, `cube`, `databricks`, `snowflake` | which semantic-layer format answers | configured, ambient per repo |
| `deployment` | `local`, `dbt_cloud` for `dbt`; `local`, `cube_cloud` for `cube`; `local`, `snowflake_account` for `snowflake`; `local`, `databricks_workspace` for `databricks`; `local` only for `ossie`, `slayer` and `cube` | which endpoint or artifact is read | configured |
| `execution` | `dex`, `vendor` | **whether dex's cost guard applies** | derived, never configured |

`execution` is the one the guards read, so it is reported on every result rather
than left to be inferred from a backend name. `dex` means dex rendered the
statement and ran it through its own connector, so the full cost handshake
applied; `vendor` means the semantic layer owns the warehouse connection and dex
never held a statement it could price or cap.

`semantic.backend` is the released spelling of the first two axes as one value and
is still accepted: `local` reads as dbt plus the local deployment, `dbt_cloud` as
dbt plus the hosted one. Setting `backend` and `deployment` together is fine while
they agree and refused when they contradict, because a config dex accepts and then
ignores is worse than one it refuses.

`--local` and `--api` override the **execution** axis for one command, which is
what lets you run the same metric both ways and compare (a local build against the
deployed production layer, for instance). They are not vendor flags: a repo has one
semantic layer, chosen once, exactly as it has one connector.

## Local backend (`--local`)

A dbt project must be present, the way DuckDB needs a local file. MetricFlow's
`explain()` renders the metric SQL through a renderer-only client that can never
open a connection or see a credential, and dex then runs that SQL through its own
spine, in order:

1. **PII request-gate.** Each grouped or filtered dimension is resolved through the
   manifest to its physical column, and that column's `.dex/` cache flag decides.
   `metric_time` is resolved to each input measure's agg time dimension, a grain
   suffix to the dimension it buckets, and a dimension defined as an expression to
   every column the expression reads (refused when dex cannot parse it). The
   evidence rules, in both directions, and the name heuristic that floors them are
   in [`pii-policy.md`](pii-policy.md). A result names each dimension that only
   the heuristic screened.
2. **SELECT-only assertion.** Before anything else touches the statement or the
   connection, the rendered SQL is proven read-only.
3. **Relation pre-check.** The rendered SQL bakes in `relation_name` from the
   compiled manifest, which routinely disagrees with the connection when the
   project was compiled elsewhere. The authority is the connection itself: each
   relation is resolved against the `.dex/` cache first, because that costs
   nothing, and anything the cache cannot resolve is resolved against the live
   inventory, the same listing `explore profile` resolves its arguments against. A
   relation this connection does not have is refused with a precise message before
   the cost handshake, so a namespace mismatch never bills a failed job. A
   same-named table in another database does not satisfy the check.

   The cache records what has been *profiled*, which is a different question from
   what exists, so it can only clear a relation and never condemn one: a model
   `transform build` created minutes ago is in the warehouse and not in the cache,
   and it is queryable straight away. What that costs is PII evidence, not access,
   so a result whose relations carry no profile says which ones and names
   `explore profile` as the fix, rather than the screening quietly weakening to the
   name heuristic with nothing said.

   A refusal is scoped to what the listing can actually settle. A relation in a
   database this connection does not carry is refused: no allowlist could bring it
   into scope, so this is the compiled-elsewhere mismatch. A relation in a listed
   schema that the listing did not contain is refused too, and says so differently,
   because that is a model not built into this target rather than a wrong
   namespace. A relation in an unlisted schema of a connected database is not
   refused: the dataset allowlist is narrower than the dbt project, dex never
   looked there, and refusing would answer a question it did not ask. An inventory
   that cannot be read settles nothing either, and the query proceeds.
4. The **cost-before-spend handshake**, then the active connector.

`--grain` is checked before any of that, against the grains the project declares
for the metrics in the query, so an impossible grain is named as such rather than
surfacing as a MetricFlow resolution error further in.

**dex owns execution here, so the full cost guard applies** exactly as it does for
`explore query`. `list` reads the catalog through the project seam
(`SemanticCatalogProject.semantic_catalog()`, described in
[`project.md`](project.md)) rather than parsing dbt's artifacts itself, so it needs
no extra and a second project format inherits a working local read path instead of
needing its own parser. For the dbt format that read is
`target/semantic_manifest.json`, so `list` still wants a project compiled at least
as far as `dbt parse`, and says so by name when it is not. `query` needs the
`[semantic]` extra (MetricFlow) and the same compiled manifest.

**The join graph is resolved where it can be.** A metric can be grouped by the
dimensions of every model its own models join to, and computing that from the
shared-entity rule is MetricFlow's job rather than something dex should restate, so
the read asks MetricFlow when the `[semantic]` extra is present. What comes back is
the same set the hosted API returns for the same layer, including paths through two
joins that a single-hop qualification scheme cannot express at all.

Without that extra, `list --local` stays what it has always been, a
dependency-free read of a compiled artifact, and reports the dimensions the project
declares. That is the narrower answer, so it is declared rather than left to look
complete: `dimension_scope` says `declarations`, and a note names the extra. The
same degradation covers a compiled manifest the resolver refuses, because it
validates the whole artifact against its own schema and can reject one dex read
without trouble; losing the catalog over the joins would be the worse outcome.

A dimension the project declares but no metric can reach stays in the list either
way, which is the half of a layer a hosted read cannot see at all.

The PII gate's column resolution comes through the same seam: the format maps every
dimension and entity token to the `(relation, column)` behind it, resolved paths
included, so a token the join resolution added is adjudicated from its column's
evidence rather than dropping to the name heuristic. A token whose reference is a
computed expression is absent from that map rather than guessed, since guessing a
column out of an expression would make the gate over-claim. The format hands the
expression over separately instead, and the gate screens every column it reads.

## Hosted backend (`--api`, dbt Cloud Semantic Layer)

Needs no local dbt project, the way BigQuery needs no local DuckDB: only a host,
an environment id, and a service token. dex talks to the dbt Cloud Semantic Layer
GraphQL API (`createQuery` then poll then read the result). The token is
discovered from `DBT_SL_TOKEN` (then the active project's `token-value` in
`~/.dbt/dbt_cloud.yml`, and never another project's), held only for the
`Authorization` header, and never written to config or an envelope. Needs the
`[semantic-api]` extra, which is an httpx client and nothing heavier: no warehouse
client, no dbt-core, and no SQL parser, because dbt Cloud renders and executes the
query and dex never sees a statement to validate. That makes this the one surface a
pure-remote deployment can run on its own, and the packaging suite holds it to that
by installing the extra alone and asserting the parser is absent.

A library caller can supply the token instead of having it discovered, with
`SemanticSource` on the engine. That matters for a process serving several end
users, where the ambient sources are process-wide and so cannot express one
principal per request; it also makes this the one dex surface that reaches a
warehouse with nothing on the filesystem, since it needs no project, no store, and
no connector. When a token is supplied, nothing ambient is read, the coordinates
included, so a stray `DBT_SL_HOST` cannot redirect the request. The CLI is
unaffected and discovers exactly as described above.

**The token is only sent to dbt Cloud.** The host can come from
`.dex/config.yml`, which a cloned repository, a fork, or a pull request writes,
and the token never does, so the two are bound before any token is read: the
host must be a bare hostname that is, or ends in `.` plus, `getdbt.com` or
`dbt.com` (`sl.cloud.getdbt.com`, `<account>.semantic-layer.<region>.dbt.com`).
Anything else is refused naming the host, with no token read and no request
sent, on every path: config, `DBT_SL_HOST`, and a supplied `SemanticSource`. The
transport checks the URL again before each request. A private-link or
single-tenant host outside those domains is admitted by exact name only, and
only from somewhere the repository cannot write: `DEX_SL_ALLOWED_HOSTS`
(comma-separated) in your own environment, or `SemanticSource(allowed_hosts=...)`
for a library caller, where the ambient variable is not read. No
`.dex/config.yml` key widens the list.

Selecting this backend is explicit: the deployment defaults to `local`, so a
deployment with no dbt project sets `semantic.deployment: dbt_cloud` in config or
passes `--api`. Leaving the default in place there is refused with that fix named,
rather than failing further in on a missing project.

**The cost guard is unavailable on this backend, and dex says so on every
result.** It asks for no `--confirm`, reports the paradigm as `hosted` with no
estimate and no ceiling, and warns on every result that dbt Cloud governs the
spend. Why no ceiling is possible here, and what a caller must not conclude from
a missing estimate, are in [`cost-controls.md`](cost-controls.md).

Both backends screen the group-by tokens and the dimensions a filter clause names.
Reading a clause is the **backend's** job, not the shared gate's, because the
dialect is the layer's: dbt's clauses are Jinja calls and another format's are not,
and a shared parser that matched nothing against a second dialect would screen half
its input while disclosing nothing (a query succeeds, no dimension is blocked, and
no note is emitted, because nothing was found to adjudicate). A backend that cannot
read its own filter dialect therefore refuses filtered queries instead of passing
them.

PII is still screened before the query is sent, and the evidence here is the
layer's own metadata rather than the `.dex/` cache. Grouping or filtering by a
PII-shaped dimension (`user__email`) is refused with a recovery hint before
anything reaches dbt Cloud.

That metadata is fetched one metric at a time and unioned, in a single request
that carries one aliased field per metric. The API's `dimensions(metrics:)` field
returns the dimensions common to **all** the metrics listed, not their union, so
asking about a whole multi-metric query at once shrinks the authoritative map as
the query grows and drops everything outside the intersection to the name
heuristic. Asking per metric is what keeps the layer authoritative for every
dimension a query touches, and the aliases keep it to one round trip. A group-by
token that carries a time grain (`user__created_at__month`) is looked up under the
dimension name too, since no dimension name carries a grain.

`metric_time` is the exception. dbt Cloud resolves it server-side, and nothing
the gate reads before sending a query says which dimension it resolves to: the
metadata is keyed by token, and a measure's agg time dimension arrives as a bare
name with no semantic model to qualify it by. So `metric_time` is screened by its
name, and the result names it among the dimensions only the heuristic screened.
Group by the time dimension's own token to have the layer's metadata adjudicate
it.

The same request carries the layer's queryable grains per metric, which is what
`--grain` is validated against. It is one more field on a document that was already
being posted, so the pre-query metadata still costs one round trip and nothing
billable.

Where the floor was all that ran, the result says so, the same way the local
backend discloses an unprofiled relation. The two silences are reported separately
because their fixes differ: a layer that answered and carries no PII metadata for a
dimension wants `config: {meta: {pii: true}}` on it in the dbt project, while a
dimension-metadata call that never answered (which degrades every ref to the
heuristic at once) wants retrying.

## Native Apache Ossie (`vendor: ossie`)

[Apache Ossie](https://github.com/apache/ossie) (incubating) is a portable
interchange format for semantic models: datasets over physical relations, fields
with multi-dialect expressions, explicit relationships, and expression metrics.
dex reads native `.ossie.yaml`, `.ossie.yml` and `.ossie.json` documents from the
repository, with no dbt project and no MetricFlow anywhere in the path.

What dex accepts, checks, links, and declines to claim is written out row by row
in [Apache Ossie compatibility](ossie-compatibility.md), with the pinned schema
hash and a named corpus case behind each claim. This section is how to use the
layer; that one is what it promises. For the whole sequence run end to end on a
local warehouse, with one document and no dbt project, read
[A native Ossie layer end to end](ossie-walkthrough.md).

It is **catalog-first**, and that is a statement about the format rather than
about how far the implementation got. Ossie specifies interchange metadata and
not a portable query runtime: no filter grammar, no join planning, no execution
semantics. So `list` answers and `query` and `values` refuse, and the refusal is
the honest answer rather than a gap. Upstream has an active working group on a
query language and a reference engine; when that lands it becomes a declared
runtime adapter with its own governed contract, not a loosening of these
commands.

### Configuring it as a semantic layer

Ossie is never a transformation project. dbt remains the project when present;
Ossie is selected only on the semantic axis, including in an Ossie-only
repository:

```yaml
semantic:
  vendor: ossie
  ossie:
    files:
      - semantics/commerce.ossie.yaml
```

Paths are relative to the repository root and confined to it: an absolute path, a
`..` that walks out, and a symlink that resolves out are each refused. Reads are
confined the way writes are, because a committed config file naming a path
outside the repository would otherwise have dex parse it, and what it parsed
would reach an envelope.

### Authoring native documents

Use `semantic ossie define|update|plan <intent> --edits-file <path|->`. The
payload has the normal Dex edits shape, and `kind` may be omitted because this
command implies `semantic_document`:

```json
{"edits": [{"path": "semantics/commerce.ossie.yaml", "content": "..."}]}
```

Every path must be listed exactly in `semantic.ossie.files`. A configured file
may be absent before `define`, allowing a new document to be planned after its
path is committed to config. Dex overlays all supplied whole-document contents
on the other configured files and validates the complete prospective layer
before storing the plan. `define` refuses an existing semantic-model name;
`update` refuses a new one; `plan` accepts and reports both. These commands do
not remove models or files.

Each document is one semantic model, flat at its root (`version`, `name`,
`datasets`, `relationships`, `metrics`), as upstream's current schema requires. A
document in the earlier wrapped shape, a `semantic_model` list of models, is
refused by its own rule, `wrapped_document`, whose message names the migration:
move the model's properties to the root, remove `semantic_model`, drop any
root-level `dialects` and `vendors`, and split a file holding several models into
one document per model, each listed in `semantic.ossie.files`.

#### Declarations on a dataset

The payload may also carry `declarations`, beside or instead of `edits`. Each
names a dataset the payload or the layer already defines and is rendered into it
field by field: the grain becomes `primary_key` on the fields exposing the grain
columns (refused by name where no field exposes one, since a key names fields),
descriptions are native, a declared aggregation becomes a dataset-scoped metric
`<field>_<agg>`, a foreign key becomes a relationship to the parent dataset's
field, population and assumptions go to the dataset's `ai_context` (the population
sentence as `instructions`, the declaration under a structured `dex` key), and
unit, NULL rule and additivity go to the field's `ai_context.dex`. Only that
dataset's list item is rewritten and a relationship is appended, so every other
byte of the document is kept; the result passes the same validation as an
authored document. `custom_extensions` is never written, because its `data` is an
opaque string and a declaration inside one could not be reviewed in a diff. The
full mapping is in [Apache Ossie compatibility](ossie-compatibility.md#declarations).

#### Derived from a declared dbt mart

In a repository with a dbt project beside the Ossie layer, `transform plan` (and
`transform declare`) on a declared mart derives an Ossie dataset for it under
`data.semantic_proposal`, on the same mapping. It is appended to the configured
document holding the datasets its foreign keys reference (or the only configured
document, where it references none) and stored as a plan of its own on the Ossie
layer, named by `data.semantic_proposal.plan_id`; apply both. Where the parents
span documents or no document can hold it, it is proposed as a document of its
own, validated the same way, with the `dex config set semantic.ossie.files` that
adopts it. If that new document's path is already in `semantic.ossie.files`, it
is included as a companion plan even before the file exists.

The preservation contract is exact and predictable: Dex does not parse and
re-serialize accepted content. Apply writes the authored bytes byte-for-byte,
including comments, quoting, ordering, and whitespace; configured files absent
from the payload are untouched. `transform apply [plan-id]` re-hashes every
target first and writes nothing if any file changed after planning, unless the
caller explicitly confirms the overwrite.

These guarantees are executable in the shipped `SemanticEditTargetContract`:
view and hash pinning, declared-surface confinement, stale-target refusal,
confirmed replacement, and atomic multi-file application. This is the
semantic-source counterpart of the editable and placement project contracts,
not an implementation of `EditableProject` or `PlacingProject`; Ossie remains
outside the transformation-project hierarchy by design.

### What a plan is checked against, and what it declines to check

The three validation layers below run over the whole prospective layer, not over
the edit alone. After them, and before the plan is stored, references are checked
against the exploration cache. **That check opens no connection and scans
nothing**: the cache is evidence, not the source of truth, so it may only
contradict a reference, never confirm the absence of one.

Two shapes refuse and store no plan:

- a dataset source absent from a namespace the cache inventoried *completely*.
  Completeness is tracked as provenance, so a partial profile can never
  masquerade as an inventory and turn a silence into a refusal.
- a column absent from a relation the cache actually profiled, in a field
  expression, a `primary_key`, a `unique_keys` entry, or either side of a
  relationship.

Everything else is a named note: no cache at all, a cache captured on a different
connector, a relation outside a completely inventoried namespace, a relation
whose columns were never profiled, and the counts of query-backed, quoted,
computed and non-SQL references that dex declined to over-validate. A closing
note states what was checked and that no connection was opened, so an unchecked
reference is never mistaken for a checked one.

### What `maintain` makes of the layer

`maintain snapshot` fingerprints the semantic axis independently of the project
axis, so an Ossie-only repository gets a baseline: `transform_layer` comes back
null, because Ossie declares no build step and a transform baseline over it would
be a baseline of nothing. Each dataset and metric is recorded with a content
hash, the relation behind it, the column each field resolves to, its declared
keys in the arity they were written, and each relationship with its full ordered
column pairs. Whether relationships and keys were captured at all is itself
recorded, so a baseline written before that was possible reports the relationship
axis as unchecked rather than as clean.

`maintain semantic` then reports a definition added, removed or changed; a source
relation that is gone; a dimension or declared key naming a column that is gone;
and a relationship whose endpoint or column pairs no longer resolve, which is
`high` because a join nothing can resolve is a broken layer rather than a stale
one. All of it is free. The command's billed half, dimension cardinality, needs a
semantic model that records which of its dimensions are categorical, and an
Ossie dataset records none, so that axis never offers a scan here.

`maintain grain` is the one place Ossie's declarations meet the warehouse for
money. A declared composite is measured as one composite through the identical
confirmation, budget and ledger machinery every other scanning command uses, and
a declaration the data does not support is a finding rather than an edit.
`maintain reconcile` has no write tier to author into, so its output for this
layer is advisory and no plan is stored.

### Two extras, three validation layers

Selecting Ossie without the `[ossie]` extra refuses by name and names the extra.
The layers sit on different tiers deliberately:

| layer | what it checks | needs |
|---|---|---|
| structure | the bundled Ossie JSON Schema: shape, types, the pinned `version`, and unknown structural keys | `[ossie]` (`jsonschema`) |
| integrity | name uniqueness at four scopes, relationship endpoints, equal key-array arity, target-key coverage | nothing |
| expression syntax | each SQL expression parses in its declared dialect | `[sql]`, which every connector extra already brings |

With `[sql]` absent the third layer degrades to a **named skipped-validation
note**, never to a silent pass. With `[ossie]` absent there is nothing to degrade
to, so the catalog refuses; the tier-1 declarations channel returns the empty view
with a note instead, because `explore` runs against raw warehouses where a
semantic layer is simply absent.

The integrity layer ports the judgment in upstream's own `validation/validate.py`
rather than reimplementing it, so dex and upstream agree about what a valid
document is. Two rules are dex's own and are marked as such in the source:
**equal `from_columns`/`to_columns` arity** (a join pairs them positionally, so
unequal lengths describe a join no consumer can resolve) and **one semantic-model
name across the whole configured set** (dex reads a set of documents together and
namespaces catalog entries `<semantic model>.<dataset>`, so two models sharing a
name would collapse onto the same entries). Both are carried upstream as consumer
findings.

### The schema is pinned by content, not by version

Upstream declares `version` as a constant that does not move when the schema
does, and the specification says the schema may change before release, so a
version check is worthless as a drift signal. dex vendors the schema verbatim and
asserts its sha256 against a recorded constant, which makes a regeneration a
reviewed diff in a commit rather than a quiet update. The document's own `version`
is still required and still checked, because upstream requires it and the schema
itself is what checks it.

The upstream commit, the hash, and the upgrade procedure are recorded beside the
schema in the installed package, at
`exmergo_dex_core/ossie/schema/PROVENANCE.md`, and the deltas between the pin and
upstream's current schema are listed in
[Apache Ossie compatibility](ossie-compatibility.md).

**State the assurance boundary plainly.** There is no external validator here the
way `dbt parse` is for dbt: neither `apache-ossie` nor `apache-ossie-dbt` is
published, and there is no Ossie runtime to load a document into. What this proves
is that a document is schema-valid and internally consistent. It does not prove
that any consumer can execute it.

### Which expression dex reads

An Ossie field or metric states a portable top-level `sql` (written in
`OSSIE_SQL_2026`, the one dialect the specification defines), an expression per
dialect under `dialects`, or both. `Dialect` is an open string, so any token is
valid. dex partitions it once: `OSSIE_SQL_2026`, `ANSI_SQL`, `SNOWFLAKE`,
`DATABRICKS` and `BIGQUERY` are read; every other token (`MDX`, `TABLEAU`,
`MAQL`, `DAX`, `THOUGHTSPOT`, or one no registry names) is preserved verbatim,
never parsed, and never a source of a physical column claim. Upstream's own
validator maintains the same partition.

Selection is deterministic given a document and a connector:

1. the active connector's own Ossie dialect, where it has one;
2. `OSSIE_SQL_2026`, the top-level `sql` first, since upstream makes it
   authoritative over an `OSSIE_SQL_2026` dialect entry;
3. `ANSI_SQL`;
4. the first other declared SQL dialect, in the document's own order.

It never falls through to a non-SQL language. DuckDB, Postgres, Redshift,
ClickHouse and Trino have no Ossie dialect of their own, so they fall to the
portable forms, which is correct and is stated here rather than left to be
inferred. Every
declared dialect is preserved on the element's `vendor_params`, along with the
datatype, the AI context, and any custom extensions, so nothing the document says
is dropped and nothing is smuggled into an unrelated field.

### The physical link needs both conditions

A field resolves to a physical column only when **the whole dataset source is
accepted as one relation identifier by the active connector** and **the selected
expression is an unquoted bare identifier**. Four cases therefore carry no column,
each documented and tested rather than emergent, and each named in a note that
says which of them applies:

| case | why not |
|---|---|
| a computed expression | a column guessed out of an expression makes the PII gate screen the wrong column and report it as evidence |
| a quoted identifier | an unquoted identifier is folded the way the warehouse folds it while a quoted one is exact, so the two need not name the same column and dex cannot tell which was meant |
| a query-backed source | Ossie documents a source as `database.schema.table` **or a query** with no portable discriminator, and a query read as a relation would reach the PII gate as physical evidence that does not exist |
| a field declaring only non-SQL dialects | dex does not read MDX, Tableau, DAX or any other non-SQL token, so it has nothing to resolve |

The relation rule is the connector's own, so the same document links on DuckDB and
does not on ClickHouse, whose relations are two parts rather than three.

### What Ossie does not carry, declared rather than absent

The catalog names its gaps per element kind, so a caller can tell a structural
absence from a field the author left blank:

- **no measures and no entities.** Ossie metrics are expressions and its joins are
  explicit relationships, so every declared field of both kinds is unavailable
  rather than the kinds being quietly empty.
- **no metric groupability.** `metrics[].dimensions` is empty and declared
  unavailable, and `--for-dimension` refuses because of that declaration rather
  than because of a vendor name. Lineage says an expression mentions a dataset; it
  does not say a field can group the metric or that a relationship path is
  executable.
- **no metric-to-dataset reference.** Lineage comes only from qualified
  `dataset.field` references that resolve, and **when nothing resolves it is
  empty**: naming every dataset in the semantic model would be the maximal claim
  dressed as a conservative one. A dataset-scoped metric (`datasets[].metrics`) is
  the exception the format itself makes: it belongs to one dataset, is listed as
  `dataset.metric`, and its lineage is that dataset whenever it names one of the
  dataset's fields.
- **no grain vocabulary.** A categorical dimension states `queryable_granularities:
  []`, which is a fact. A time dimension leaves it unset, because Ossie was never
  asked and an empty list there would positively state that no grain is queryable.
- **no metric composition.** A possible metric-to-metric reference stays opaque
  expression text: Ossie has not defined its grammar or scope, and promoting one
  would turn an interpretation into a fact.

### What the declarations reach in `explore`

Ossie satisfies none of the project tiers and never becomes the transformation
project, so this is the only route its declarations have into exploration. An
Ossie-only repository still contributes all of it. A key and a relationship's
`from_columns` and `to_columns` name **fields** (upstream's Name Resolution), so
each member reaches the warehouse through its field's own physical link; a key or
relationship any of whose fields links no column is opaque as a whole, named in a
note, and never verified or probed:

- a single-column `primary_key` or `unique_keys` entry becomes a declared unique
  key;
- a multi-column one becomes a declared composite grain, kept whole and **never**
  also split into single keys, which would be a much stronger claim;
- a single-column relationship becomes a declared join at confidence 1.0;
- a **composite** relationship remains one declaration with its ordered column
  pairs intact. Map, relationships, diagram, and `--verify` consume the full
  tuple; no first-column proxy is emitted or measured.

`explore map --use-project` marks each source relation with the Ossie semantic
models sitting on it, and rewrites that mark on every read, so a dataset dropped
from the layer clears rather than leaving a stale claim. `explore profile
--use-project` reports a declared `primary_key` as the grain at either arity,
noting any disagreement with measurement rather than replacing it silently, and
never reports a `unique_keys` entry as the grain. It also carries `declaration`,
read from `ai_context.dex`, with no dbt project needed; SLayer and Cube do the same
from `meta.dex`. Where a dbt model declares the same relation its declaration is
reported, and `notes` says so. `explore relationships --verify` measures a declared
composite as one complete tuple. A measurement never revises a declared join's confidence: it stays at the
1.0 the document asserts, and a probe that finds the parent largely missing is
reported as a finding instead.

Where a declared relationship is contributed through more than one channel and
the two declarations join the same pair of datasets on different columns, both
are kept and the disagreement is reported as a conflict. dex does not pick a
winner between two things a repository asserts.

### Upgrading the pinned schema

The pin lives in four places and two of them are asserted by an offline test, so
the procedure is written out once in
[Apache Ossie compatibility](ossie-compatibility.md#upgrading-the-pin). Follow it
there rather than from memory; updating the hash alone is not an upgrade.

## SLayer models (`vendor: slayer`)

[SLayer](https://github.com/MotleyAI/slayer) keeps a semantic layer as YAML model
files validated by pydantic. dex reads the configured model files from the
repository, with no MetricFlow in the path and with SLayer itself never touching
the warehouse: no datasource is opened, and SLayer's storage is never opened
either, because opening it runs layout migrations that move and rename files.

```yaml
semantic:
  vendor: slayer
  slayer:
    base_dir: semantics/slayer          # SLayer's storage root, in the repository
    models:
      - models/warehouse/orders.yaml    # models/<data_source>/<name>.yaml
      - models/warehouse/customers.yaml
```

The `[slayer]` extra pins one exact SLayer release (`motley-slayer==1.8.4`), and
selecting the vendor without it refuses by name with `reason: prerequisite`.

### What a model file is checked against

Each file is read with `yaml.safe_load` and validated by SLayer's own
`SlayerModel`, so what dex accepts is what the pinned release accepts. On top of
that, and before any of it reaches a catalog:

- **the format version.** `SlayerModel` migrates an older `version` while parsing
  and reads a newer one best-effort. dex checks first and refuses anything but the
  pinned release's current format (15 at 1.8.4), naming both numbers. A file with
  no `version` is stale, because SLayer's storage reads it as version 1.
- **the path.** A file has to sit where SLayer keeps it,
  `models/<data_source>/<name>.yaml`, with its `name` and `data_source` agreeing.
- **the set.** A model name declared twice refuses every file declaring it, since
  SLayer resolves joins and references by name. A join to a model the set does not
  hold, or to a column the target does not declare as a base column, refuses the
  model declaring it, and that runs to a fixed point.
- **unknown keys.** `SlayerModel` and every model nested in it ignore a key they
  do not declare, so a field SLayer does not have validates and does nothing.
  dex compares every mapping with the fields the pinned release declares at its
  level (model, column and its `format`, saved measure, aggregation and its
  `params`, join) and names each other key as `unknown_key`, with what SLayer
  uses instead where the key is a MetricFlow habit. Reading, this is a warning:
  SLayer reads the file, so dex does too. Authoring refuses it (below).

Every refusal names the file and the element (`columns['order id'].name`,
`joins[0].target_model`). One broken file leaves the rest readable: the catalog
answers for the models that read and carries a note for each that did not, and it
raises only when none could be read.

### How SLayer maps onto the catalog

dex's catalog is shaped by MetricFlow, and SLayer is shaped differently:

| SLayer | catalog |
|---|---|
| `SlayerModel` | a semantic model, on the relation `sql_table` names. A model backed by `sql` or `source_queries`, or a `sql_table` that is not fully qualified for the connector, carries no relation and a note says why |
| `Column` | a dimension, keyed `model.column`, the reference a SLayer query uses. `time` for `DATE` and `TIMESTAMP`, `categorical` otherwise. The `column` is the physical one behind it, and `None` for an expression or a quoted identifier |
| `Column` of `type: ARRAY` | a list column (SLayer 1.8). Listed, keyed `model.column`, with `data_type: ARRAY`, its `element_type` and `groupable: false` under `vendor_params`, and in no metric's groupable tokens: SLayer refuses to group on a whole list. Its elements are a second dimension, `model.column.value`, typed from `element_type` (`time` for a `DATE` or `TIMESTAMP` element), groupable by every metric of the model, with the same physical `column`. A list whose `element_type` is `UNKNOWN` (a list of lists or structs) has no `.value` row, since SLayer has no element to reach |
| saved `ModelMeasure` | a metric of type `formula`, named `model.measure`, with the formula under `composition.expr`, the model's filters under `filter`, and every column of its own model as a groupable token |
| `Column.filter` | part of a metric's `filter` where every aggregation in its formula reads a column carrying that one filter, since a filtered column is where SLayer puts a predicate meant for one metric. A formula that aggregates filtered and unfiltered columns (a ratio over a filtered side) is narrowed in part only, so the column filter is not the metric's. A formula SLayer's parser could not read reports only the model's filters, with a note |
| `default_time_dimension` | the model's `agg_time_dimension` and each of its metrics' `time_axis`, resolved the way SLayer resolves it (the declared column, else the model's only date or timestamp column) |
| `Aggregation` | named in a note: a function a formula applies to a column, not an element that answers a number |
| `Column.primary_key`, `Column.unique` | declared keys, through the declaration channel |
| `ModelJoin` | a declared relationship with every ordered pair, through the declaration channel |

What has no home is declared in `unavailable` rather than left empty:

- **no measures and no entities.** A saved measure is a formula with no
  aggregation of its own, and a column becomes an aggregation input only inside a
  query, so nothing is a measure in the catalog's sense. SLayer has no entities;
  its keys and joins reach `explore` through the declaration channel instead.
- **no label, `model_ref` or primary entity on a semantic model.**
- **no `input_measures` and no queryable grains on a metric.**

`dimension_scope` is `declarations`: a metric's groupable tokens are its own
model's columns, and columns reached through a join are not listed, because which
paths SLayer accepts depends on join arity it resolves at query time.

**What is never read.** A `Column` can carry `sampled`, `sampled_values` and
`distinct_count`, values and cardinalities SLayer cached from the warehouse. None
of them reaches the catalog, the declarations, or the fingerprint, since values
reach agent context only through `explore query`'s firewall. `meta` is not carried
either.

### Derived from a declared dbt mart

In a repository that keeps dbt for its models and SLayer for its semantics, a
model declaration (`transform plan` with `declarations`, or `transform declare`) on
a mart under `transform.marts_paths` derives the SLayer model it states, through
the same per-vendor hook that derives a MetricFlow semantic model under
`vendor: dbt`:

- the grain is `primary_key: true` on each grain column, a composite grain
  included;
- a `foreign_key` with `references` is a `many_to_one` join to the SLayer model
  already sitting on the parent's table, and where none does, no join is invented;
- every declared column is a column, typed from the SQL's casts or the profiled
  cache, and the first `time` column is the `default_time_dimension`. A list
  type (DuckDB and Postgres `VARCHAR[]` and `text[]`, BigQuery `ARRAY<STRING>`,
  Snowflake `ARRAY` or `ARRAY(VARCHAR)`) is `type: ARRAY` with the
  `element_type` its element names, `UNKNOWN` where the element is not a scalar
  (a list of lists or structs, a semi-structured Snowflake `ARRAY`). Redshift's
  `SUPER` is a document, not a list, and is not typed;
- a declared aggregation is a saved measure `<column>_<agg>` (formula
  `<column>:<agg>`); a `semi_additive` measure is left to the author, since SLayer's
  `last` is not a total across entities on the last period;
- the population and assumptions sit in the model's `meta.dex`, units, NULL rules
  and additivity in each column's, and the population also closes the model's
  description as one sentence. It is never a `filters` entry: the mart's SQL
  already enforces it.

`sql_table` takes the `database.schema` the SLayer models on the project's other
models share, else the relation the compiled dbt manifest names (with a note,
since that is whatever target compiled it last), else the bare table name as a
named limitation. The model is validated by exactly the checks `semantic slayer
define` runs and read back through the SLayer catalog. Where its path,
`models/<data_source>/<mart>.yaml`, is already under `semantic.slayer.models`, it is
stored as a plan of its own on the SLayer layer beside the dbt plan
(`data.semantic_proposal.plan_id`; apply both); otherwise it is proposed with the
`dex config set` that adds the path. `semantic slayer define|update|plan` take
`declarations` too, and there they annotate a model the payload or the layer
already defines. Nothing opens SLayer storage, a datasource, or a warehouse.

### What SLayer's declarations reach in `explore`

- a sole primary-key column, or a `unique` column, becomes a declared unique key;
  several primary-key columns become one composite grain in declared order, never
  also split into single keys;
- a join becomes a declared relationship at confidence 1.0, written child to
  parent: the joining model is the child, except where `cardinality` is
  `one_to_many`. A single-pair join is also a foreign key, except where
  `cardinality` is `many_to_many`, which says the far side is not a key;
- `explore map --use-project` marks each relation with the SLayer models on it,
  and `explore profile|map --use-project` report the primary key as the grain and
  `meta.dex` as `declaration`.

### Governed `query` and `values`

**SLayer renders, dex executes.** SLayer has a query runtime of its own, but it
executes through SLayer's datasource connection, which carries credentials dex
does not read and spends outside the cost guard and the query firewall. So dex
never calls it. SLayer is handed a query and the model files dex already
validated, renders the SQL it would run as a dry run (`dry_run=True`), and returns
before any SQL client exists. That SQL reaches the warehouse only through the same
spine the local MetricFlow backend uses, so `execution` is `dex`, the full cost
guard applies, and no cost-guard-unavailable warning is attached. No datasource
and no SLayer storage is opened, and the storage SLayer renders against refuses
every write.

`explore semantic query` runs in the local backend's order, because the order is
the safety contract:

1. **The PII request-gate**, on every grouped column and every column a `--where`
   clause names. A clause is read with SLayer's own filter grammar, against the
   model the query is rooted at: a bare column belongs to that model, and a dotted
   one is walked through the model's declared joins, so a filter on a joined PII
   column is caught too, including inside an aggregation's argument. A saved
   measure named in a clause (`revenue > 100`) is read as the columns its formula
   reads, since that is what SLayer renders in its place. Each column is looked up
   in the `.dex/` cache through the catalog's physical columns, and a column
   defined by `sql` through every column that expression reads, with the name
   heuristic as the floor. A result names each column that only the heuristic
   screened. A clause dex cannot read is refused rather than screened by half.
   A list column's elements (`tags.value`, grouped or filtered) are screened as
   the list column they read: the profile's flag on it, its confidence and any
   `pii_overrides` entry decide, the heuristic floor reads the list column's
   name, and a refusal names `model.tags.value`, never the element model SLayer
   resolves it to. `explore profile` flags a list from its element's type, so
   `email VARCHAR[]` and BigQuery's repeated `ARRAY<STRING>` are flagged as a
   string column of that name would be. A saved measure that answers with a column's
   values rather than a number about it (`min`, `max`, `first`, `last`, `median`,
   `percentile`, `collect`, or the model's own custom aggregation) has the columns it aggregates screened
   as grouped columns, so `collect(email.value)` is refused where grouping by
   `email.value` would be; a formula dex cannot read refuses the query.
2. **The grain check**, then **translation** into a SLayer query, which refuses
   whatever this release does not map (below).
3. **A dry-run render**, in the dialect of dex's own connector. A SLayer resolution
   error is redacted and reported as `could not resolve the metric query`, as
   MetricFlow's is.
4. **The governed spine**: SELECT-only, the relation pre-check against the
   connection's own inventory (a relation the connection lacks is refused before
   spend, with a hint to correct the model's `sql_table`), the cost handshake,
   dex's connector, and the columnar cap.

What a query can say, in this release:

- **A metric is a saved measure**, named `model.measure`. Every metric in one query
  sits on the same model, because a SLayer query is rooted at one model and
  choosing a root for metrics on several is a modelling decision dex will not make
  for the caller. An ad-hoc formula (`sum(amount)`) is refused: SLayer would accept
  it, but it is a definition written at query time that the layer never reviewed.
- **`--group-by` takes the root model's own columns**, `model.column`, which is what
  the catalog reports as groupable (`dimension_scope: declarations`). A column on a
  joined model is refused by name, even where the layer declares the join.
- **A list column groups by its elements**, `model.column.value` (SLayer 1.8's
  `type: ARRAY`): one row per element, NULL elements left out. dex sends the
  query with SLayer's `to_many_handling: associate`, so each element row counts
  the parents holding that element once, and a result note says the rows overlap
  and do not sum to the metric's total. SLayer's default, `broadcast`, would
  repeat the metric's whole total on every element row. A parent with an empty
  or NULL list is in no row. Grouping by the whole list (`model.column`), or
  reading its values, is refused before anything renders, naming the `.value`
  token. Redshift has no native lists, so there a list column in a grouping, a
  filter or `values` is refused by name.
- **`--grain` buckets the model's `default_time_dimension`** at one of SLayer's
  built-in granularities: `second`, `minute`, `hour`, `day`, `week`,
  `week_sunday`, `month`, `quarter`, `year`. A datasource's custom grain is not
  available, since dex reads no datasource, and a model with no time dimension
  refuses `--grain`. Grouping by the time column as well folds it into the bucket.
- **`--where` is SLayer's filter syntax**, passed to SLayer verbatim once the gate
  has read it. A clause carrying `{variable}` syntax is refused, because SLayer
  fills a placeholder from the model's declared defaults after the gate has
  screened the clause; write the value in. List membership reads like any
  other clause: `contains(tags, 'dbt')`, `contains_any(tags, ['dbt', 'sql'])`,
  `contains_all(tags, ['dbt', 'sql'])` and `tags.value = 'dbt'` are screened as
  the `tags` column and run.
- **`--order-by`** (`-token` for descending) names one of the query's own metrics or
  grouped columns. Anything else would reach a column the gate never screened.
- **Result columns are named `model.column`** on every connector. BigQuery rejects
  a dotted output column, so the statement emits `orders___status` there and dex
  renames it on the way back. Redshift folds a quoted name to lowercase unless
  `enable_case_sensitive_identifier` is on, so a model spelt `Orders.Status`
  comes back as `orders.status` and dex restores the model's spelling; two result
  columns that differ only in case are refused there, since the rows could not
  tell them apart.
- **A week starts on the day its grain names.** `week` is Monday-based and
  `week_sunday` Sunday-based on every connector. Snowflake's own week truncation
  follows the account's `WEEK_START`, so dex rewrites it to a Monday computed with
  `DAYOFWEEKISO`, which ignores that setting.

`explore semantic values` runs the same spine behind a different front. The token
is resolved against the catalog first, so an unknown dimension, or an unknown
scoping metric, is refused by name. The values gate then refuses a PII-flagged
dimension before anything renders. The render is a dimension-only query (one
column, no measure, `distinct_dimension_values`), rooted at the dimension's own
model, so `scoped_to` is empty and the model's own filters still apply: the domain
is the column's values among the rows the model keeps. `--metric` roots it at that
metric's model instead, the dimension must be one the metric groups by, and
`scoped_to` names the metric. A grain suffix (`orders.ordered_at__month`) buckets a
time dimension and is refused on a categorical one. A list's elements are a
dimension of their own (`posts.tags.value`, `posts.posted_on.value__month`), and
the whole list is refused, naming that token. There is no escalation to a
metric: a SLayer dimension is a column of its own model, so the unscoped form
always answers. SLayer's own value profiling (`update_column_sampled`, the samples
it caches in a model file) is never reached.

**Which connectors.** A connector joins only once a golden of the SQL SLayer renders
for it has been read for that dialect:

| connector | |
|---|---|
| DuckDB, BigQuery, Snowflake, Postgres, Redshift | supported |
| Databricks | refused: SLayer buckets a timestamp with Spark's `TRUNC`, which answers NULL below a week, and (with a sqlglot before 30.34) renders a median with `PERCENTILE_APPROX`; both run and return wrong numbers |
| ClickHouse | refused: SLayer probes the server through a live client while preparing a correlated semi-join, which a dry run would not survive |
| Trino | refused: SLayer has a Trino dialect, but no golden of its rendered SQL has been read yet |

Any other connector is refused too, rather than rendered in SLayer's Postgres
fallback, because that SQL would run and the numbers would be wrong. `--api` is
refused, since dex reads no hosted SLayer.

Not in this release: a dimension reached through a join, an ad-hoc formula, and
SLayer's row-level policy.

### What `maintain` makes of the layer

`maintain snapshot` fingerprints each model (excluding the values SLayer caches,
so a re-profile is not a definition change), each saved measure, each declared
key, and each join with its full ordered pairs and its declared `cardinality`.
No `maintain` command opens a SLayer datasource or SLayer storage: every axis
reads the model files and the metadata dex captured through its own connection.

- **Semantic.** The layer-neutral detection runs on the fingerprint unchanged: a
  definition added, removed or changed, and a dimension, key or join naming a
  column that is gone. The fingerprint also records the vendor, the SLayer
  release and the model format version. A content hash is a hash of what the
  pinned release made of a file, so an upgrade changes every hash without anyone
  editing one: a release or format change is reported once, as
  `semantic_format_changed`, and definitions are not compared by content until
  `maintain snapshot` baselines the new format. Added and removed definitions
  are still reported. A move from another vendor is `semantic_vendor_changed`,
  and no definition is compared across it.
- **Grain.** Every declared key, from `primary_key` (a composite one measured
  whole) and `unique`, is checked for uniqueness on the model's table, and a
  failure is `declared_grain_not_unique`. Each join's declared `cardinality` is
  measured too: `many_to_one` says the target's join columns are unique,
  `one_to_one` says both sides' are, and a side that is not is
  `join_cardinality_exceeded`, because every row on the other side can then
  match several and anything aggregated across the join is counted more than
  once. A `one_to_many` join is read the other way round. A join declaring no
  cardinality is named in `warnings` as unchecked, never passed silently.
  Each join's orphans are measured as well. A join the baseline measured is
  compared with its earlier fraction (`join_orphans_increased`); one declared
  since, or already over the bound when the baseline was pinned, is held to a
  20% orphan bound (`declared_join_orphans`). A `many_to_many` join states no
  containment, so it is held to no bound.
- **Schema.** SLayer's `validate-models` compares each `sql_table` model with the
  live schema through SLayer's own datasource connection, which carries
  credentials dex does not read. dex runs the same comparison instead, through
  SLayer's pure entry points (`diff_sql_table_model`, `compute_datasource_drops`),
  on the columns and types dex's own metadata reports. A declared column the
  table no longer has is `declared_column_missing`; one whose declared type is in
  another of SLayer's buckets (number, string, boolean, temporal, and a list,
  `ARRAY`) than the warehouse's is `declared_type_conflict`; a model whose table was in the
  baseline and is gone is `declared_relation_missing`; and a model that loses a
  join, measure or filter only because another drop cascaded into it is
  `declared_dependency_dropped`. Each of those carries the model's whole removal
  as SLayer computes it, except `declared_type_conflict`: SLayer reports a retype
  through `retype_findings` and removes nothing, so that finding carries SLayer's
  remedy (`remedy_kind` and `remedy`, such as "set the column's type to TEXT")
  and reconcile proposes it as advisory rather than cutting the column. The
  remedy alone can leave a broken metric (a measure summing a column that is
  now TEXT), so the finding also lists `breaks_measures`, each saved measure the
  proposed type cannot aggregate, and the remedy says they have to go or change;
  `semantic slayer update` refuses the type change while one remains. A
  column the warehouse now holds as a list (`VARCHAR[]`, `ARRAY<STRING>`, a
  Snowflake `ARRAY`) is SLayer's re-ingest case, `remedy_kind: reingest`, and the
  finding also carries the `element_type` the warehouse names; a list counts
  only, so a measure summing or distinct-counting it is in `breaks_measures`. The
  element type itself is not compared: a list of text that became a list of
  integers is not a finding, as it is not in SLayer. A warehouse type dex cannot
  place in a bucket is never
  reported as a conflict, a column matches case-insensitively when exactly one
  does, and a model backed by `sql` or `source_queries` is named as not compared,
  because SLayer checks those by running the query.
- **Reconcile.** `maintain reconcile` turns those removals into edits of the
  model files and stores them as a plan of their own, through the `semantic
  slayer update` route and its validation, reported as `data.semantic_plan_id`
  beside any dbt plan. Each removed entry is cut out by the lines it occupies, so
  comments and formatting survive and the diff shows the removal alone; an entry
  that cannot be cut that way (a flow-style list) leaves the proposal advisory
  rather than reformatting the file. A model whose table is gone is never
  removed: deleting the file is advisory, because a vanished table is as often a
  rename as a retirement. A type conflict is advisory and cuts nothing: it names
  SLayer's remedy (change the declared type with `semantic slayer update`), or
  restoring the warehouse type if the change was not intended. For a column that
  became a list, SLayer's remedy is `slayer ingest`, which would rewrite a file
  dex owns, so the proposal states the declaration it leads to instead
  (`type: ARRAY` with its `element_type`, grouped by `column.value`) and names
  the measures to remove.

### Authoring SLayer models

The repository's SLayer model files are the source of truth, and dex writes them
through plan and apply like every other edit. They are not generated from dbt with
`slayer import-dbt`, which is one-way and turns dbt references into bare model
names, losing custom schemas and aliases.

Use `semantic slayer define|update|plan <intent> --edits-file <path|->`. Each edit
is one whole model file, and `kind` may be omitted because the command implies
`semantic_document`. A path is written exactly as `semantic.slayer.models` lists
it, relative to `semantic.slayer.base_dir`:

```json
{"edits": [{"path": "models/warehouse/orders.yaml", "content": "..."}]}
```

The write surface is that list and nothing else. A datasource file (it carries
connection credentials), `priority.yaml`, SLayer's search index and memories, a
model file nobody configured, and a path outside the storage root are refused, as
is a configured model symlinked anywhere but the storage root's `models/`. To add
a model, add its path to `semantic.slayer.models` first (`dex config set`), then
`define` it: a configured file may be absent until then.

dex overlays the edits on the other configured models and validates the whole set
they would leave before storing anything, with no warehouse connection and without
opening SLayer's storage:

- every model parses as the pinned release's current `SlayerModel`. An authored
  file must carry the current `version`; a lower one is refused, naming the
  version dex expects, because SLayer would rewrite the file on its next save;
- names are unique, and each file sits at `models/<data_source>/<name>.yaml`
  agreeing with the model inside;
- every join's `target_model` is in the set, and every join pair names a column
  both sides have;
- an edited model's `default_time_dimension` names one of its columns (the reader
  only warns about this; a model dex is about to write is held to more);
- an edited model carries no key the pinned release does not declare at its
  level. The reader only warns about one too, and the refusal names the file,
  the element (`measures['revenue'].agg`) and the release, since SLayer would
  ignore the key and dex would be writing one that does nothing;
- an edited model's saved measures parse with SLayer's own formula parser, with
  sibling measures available by bare name. SLayer checks scalar calls inside a
  formula with sqlglot, so without the `[sql]` extra this check is skipped and a
  note says so;
- an edited model's saved measures aggregate each column with an aggregation
  SLayer allows on it: a sole primary key only counts, takes `min`/`max` or
  collects; a column's `allowed_aggregations` is a whitelist; otherwise the
  column's type decides (TEXT, DATE and TIMESTAMP have no `sum` or `avg`). SLayer
  applies this rule only when it binds a query, so without the check
  `amount:sum` over a TEXT column would validate, be listed and fail every query.
  A model's own custom aggregation is exempt, as it is in SLayer. A file dex did
  not author still reads, and the catalog's notes name the measure
  (`aggregation_not_applicable`).

Every refusal names the file and the element. `define` refuses a model that
exists, `update` one that does not, and `plan` reports both under `defined` and
`updated`. These commands remove no model and no file.

`transform apply` re-hashes every target, validates the set again, and writes the
authored bytes exactly (comments, key order and line endings included), all files
or none. **dex owns the configured model files.** SLayer's own tooling rewrites
model files it saves (`slayer serve`, `slayer ingest`,
`slayer validate-models --persist-cardinality`, a storage migration on open), and
a file rewritten after planning no longer matches the plan's pin. The apply
refuses, and the conflict says SLayer's storage is the likely author and that the
plan has to be remade with `semantic slayer plan`; `--confirm` overwrites the
change deliberately instead. Keep SLayer tooling from writing the files dex owns.

Not in this release: propagating a rename or a removal, and grounding authored
models against the warehouse or the exploration cache. Both stay dbt-only.

## Cube models (`vendor: cube`)

[Cube](https://github.com/cube-js/cube) keeps a semantic layer as cubes and views
in YAML (or JavaScript) model files. Dex reads the configured plain-YAML files
from the repository statically, validated by its own port of Cube's model rules.
It needs no Node runtime, no Cube server and no `cube_dbt`, and reading the layer
opens no warehouse connection and writes no file.

```yaml
semantic:
  vendor: cube
  cube:
    files:                       # exact paths, relative to the repository root
      - model/cubes/orders.yml
      - model/cubes/customers.yml
      - model/views/sales.yml
    data_source: default         # the Cube data source dex is connected to
    url: http://localhost:4000/cubejs-api   # the Cube server dex asks; never a credential
```

Cube has two deployments, and on each of them `--local` and `--api` choose who
executes, leaving the deployment alone:

| | `--local` (`execution: dex`) | `--api` (`execution: vendor`) |
|---|---|---|
| `deployment: local` (a Cube Core you run) | the default: Core renders over `/v1/sql`, Dex executes | Core executes over `/v1/load` |
| `deployment: cube_cloud` (the same files on Cube Cloud) | Cloud renders, Dex executes, held to the files | the default: Cloud executes, catalog from Cloud's `/v1/meta` |

`files` is an exact allowlist, like `semantic.ossie.files`: no globs, no absolute
paths, no `..`, no duplicates. `.yml`, `.yaml` and `.js` are accepted;
`globals.py`, `cube.py` and `cube.js` configure a Cube deployment rather than
declare a model, and are refused by name. `url` may carry no user, password,
query string or fragment, since the file is committed. `url` is read by
`explore semantic`: it defaults to `http://localhost:4000/cubejs-api` under
`deployment: local` and has no default under `cube_cloud`, and `DEX_CUBE_URL` in
the environment beats it. To run a Cube Core for Dex locally,
`scripts/setup_cube_dev.sh --db <type>` starts a render-only one (it holds no
warehouse credential) and `--execute` an executing one for `--api`. The `[cube]` extra is the
dialect engine (`exmergo-dex-core[sql]`), which every connector extra already
carries; selecting the vendor without it refuses by name with
`reason: prerequisite`.

In short:

- **Plain YAML is read, nothing else is guessed.** A `.js` file, a YAML file
  carrying Jinja and a cube or view using `extends` are compiled-only: named in
  the catalog's `notes` and `compiled_only`, never translated.
- **Each file is validated** by Dex's own port of Cube's model rules, and every
  refusal names the file and the element.
- **Cubes and views are semantic models.** Dimensions are keyed `cube.member`,
  aggregating measures are measures and metrics, calculated measures are `ratio`
  or `derived` metrics, and `primary_key` and joins reach `explore` through the
  declaration channel at confidence 1.0. Cube has no entities, declared in
  `unavailable`.
- **`query` and `values`: Cube renders, Dex executes.** Dex asks the Cube server
  at `url` to render the query over `/v1/sql` and runs the SQL through its own
  connector under the PII gate and the cost guard, `execution: dex`. Before
  rendering it holds every member the query names to the server's `/v1/meta`,
  and refuses a server serving a different model, a plan read from a
  pre-aggregation, more than one statement, or SQL rendered for another
  warehouse. Members are `cube.member`; a time grouping names its dimension with
  the grain suffix (`orders.ordered_at__month`); `--where` is Cube's JSON filter.
  The token is minted from `CUBEJS_API_SECRET` (environment only); a host other
  than loopback needs `DEX_CUBE_ALLOWED_HOSTS`. DuckDB, Postgres, BigQuery,
  Snowflake, Redshift, ClickHouse and Trino; needs `[cube]` and `[semantic-api]`. In full:
  [Querying: Cube renders, Dex executes](cube-compatibility.md#querying-cube-renders-dex-executes).
- **`--api`: Cube executes** over `/v1/load`, on any warehouse Cube supports,
  `execution: vendor`. The PII gate still runs before anything is sent (the
  model's own `meta: {pii: true}`, the profiled column behind the member, the
  name heuristic), a Core is still held to the files, and every result carries
  a `cost guard unavailable` warning, since Cube has no API that prices a query.
- **Cube Cloud** (`deployment: cube_cloud`): Cube Cloud executes by default and
  the catalog is the deployment's compiled `/v1/meta`, which answers JS, Jinja
  and `extends` but names no relation, and every result says it was not checked
  against the files; `--local` has Cloud render and Dex execute, held to the
  files. The token is `CUBE_API_TOKEN` (or a host-supplied `SemanticSource`),
  sent only to `*.cubecloudapp.dev` / `*.cubecloud.dev` or a host named in
  `DEX_CUBE_ALLOWED_HOSTS`. In full:
  [Cube Cloud](cube-compatibility.md#cube-cloud-deployment-cube_cloud).
- **`semantic cube define|update|plan` authors the files** through plan/apply,
  whole plain-YAML files written byte-for-byte, validated as one prospective set
  by the same rules the reader runs, with a key Cube does not declare refused in
  a file the plan writes. JS models, `globals.py`, `cube.py`/`cube.js` and
  compiled-only files are refused by name. Declarations annotate a cube, rewriting
  only its own entry in its file.
- **A declared dbt mart derives a cube** of its own, `<dir>/<mart>.yml`:
  `primary_key` on the grain dimensions, every other role a dimension, declared
  aggregations as measures named after the column, `many_to_one` joins from
  foreign keys to the cube on the parent's table, and the population as
  `meta.dex` plus one sentence in the description, never a filter or a segment.
  It is stored as a plan of its own beside the dbt plan where its path is already
  in `semantic.cube.files`, and proposed with the `dex config set` that adds it
  otherwise.

- **Every `maintain` axis runs on the layer**, beside a dbt project or with
  none, without a Cube server: compiled-only definitions recorded by their
  content and never reported clean, `primary_key`s and each join's
  `relationship` measured on the grain axis, categorical dimensions re-counted,
  members' columns and types held to Dex's metadata on the schema axis, and the
  removals planned through `semantic cube update` under `data.semantic_plan_id`.

What Dex accepts, checks, maps and declines to claim, rule by rule, is in
[Cube compatibility](cube-compatibility.md).

## Databricks Metric Views (`vendor: databricks`)

Databricks Unity Catalog [Metric Views](https://docs.databricks.com/aws/en/uc-semantics/metric-views/yaml-reference)
define a semantic layer as YAML: a source, nested joins, fields (dimensions) and
measures. Dex reads the configured Metric View YAML files from the repository
statically, validated by its own port of the YAML 1.1 rules, with the catalog
mapping ported from the `databricks` spoke of apache/ossie-converters. Reading the
layer opens no Databricks connection, never deploys anything, and writes no file.
To read the Metric Views deployed in Unity Catalog with no file at all, set
`semantic.deployment: databricks_workspace` (see
[Reading Unity Catalog alone](#reading-unity-catalog-alone-deployment-databricks_workspace)).

```yaml
semantic:
  vendor: databricks
  databricks:
    files:                       # exact paths, relative to the repository root
      - semantic/views/orders.yaml
      - semantic/views/customers.yaml
```

- **The file is the YAML body.** Each file is the document `CREATE VIEW ... WITH
  METRICS LANGUAGE YAML AS $$ ... $$` holds, and the view is named after the
  file's stem. A `.sql` file is refused by name, as are two files with one stem.
- **`files` is an exact allowlist**, like `semantic.ossie.files`: no globs, no
  absolute paths, no `..`, no duplicates; `.yaml` or `.yml`.
- **The `[metric-views]` extra** is the dialect engine (`exmergo-dex-core[sql]`),
  which every connector extra carries; without it, selecting the vendor refuses by
  name with `reason: prerequisite`. `databricks:` at the top level of the file is
  the warehouse connector's target, a different section.
- **Version `1.1` only.** Any other version refuses the view, naming the re-save
  that upgrades it.
- **A view is a semantic model** on its source. Fields are dimensions keyed
  `view.field`. A measure that is one aggregate is a measure and a `simple` metric;
  `MEASURE(a) / MEASURE(b)` is a `ratio`, anything else is `derived`. Joins are
  declared relationships with their key pairs and arity, and `rely.at_most_one_match`
  is a declared unique key on the joined table. All of them reach exploration
  with `--use-project` at confidence 1.0. Entities, time grains, `parameters`,
  `materialization`, window and `partition` measures and wildcards are declared or
  named rather than invented.
- **`query` and `values` run governed on the Databricks connector** (#1362):
  `SELECT ... MEASURE(<measure>) ... FROM <deployed view> GROUP BY ALL`, rendered
  by dex, found by the file's stem with a warehouse-free Unity Catalog listing,
  priced from the base tables the request reaches, and executed through dex's
  connector under `STATEMENT_TIMEOUT`. `values` runs the PII gate first.
- **The deployment is held to the file** (#1363). Before a governed query is
  priced, the deployed view is read back from Unity Catalog (`tables.get`, whose
  `view_definition` holds the YAML body; no warehouse) and validated as a file
  is, so another spec version refuses it. Everything the query relies on is
  compared: the `source` and `filter`, each member and every member it reads,
  a grained field's `format`, and every join those reach with `on`/`using` and
  `rely.at_most_one_match`. Expressions compare as parsed SQL with identifiers
  folded, so reserialization and case are not differences. A difference refuses,
  naming the member and the field.
- **`list --deployed` reads the views deployed from the files**, explicitly: a
  plain `list` never contacts Databricks. The catalog says `source: deployed`,
  and `coverage` names, per view, where it is deployed and whether it was read
  `full`, `limited` (elements the reader refused in the read-back) or `refused`
  (not deployed, ambiguous, refused to this identity, browsable without its
  definition, or not valid), so a partial read is never presented as the layer.
- **The repository against the deployment is not drift.** As for Snowflake
  below, `maintain` compares the files with the baseline it accepted, never with
  the workspace; a deployed view that differs from its file is reported where it
  is used (the query refuses), not as a drift finding.
- **`maintain` reads the fingerprint**: definition drift on `maintain semantic`
  (a view re-saved in another spec version is `semantic_format_changed`), and
  each `rely` key and join arity measured by `maintain grain`. `maintain schema`
  holds each view's fields, measures, `filter`, joins and query sources to the
  warehouse metadata (the four `declared_*` codes, naming the view, the element
  and the column), and `maintain reconcile` cuts the removals out of the view
  files through `semantic databricks update` (#1259).
- **The Ossie bridge** (#1260): `semantic databricks ... --from-ossie <file>`
  proposes a view from an Ossie document, and
  `semantic ossie ... --from-metric-view <file>` proposes an Ossie document from
  a view. Both go
  through Dex's port of the converter, held to its fixtures, with every lossy
  element named in `data.bridge`. See
  [The Ossie bridge](databricks-metric-views-compatibility.md#the-ossie-bridge).
- **Authoring is `semantic databricks define|update|plan`** (#1258): whole files
  on `semantic.databricks.files`, validated by the same port with an unknown key
  and `fields` beside `dimensions` refused on write, stored as a plan and written
  by `transform apply`. A declared dbt mart derives a Metric View (its population
  carried as the comment's last sentence, never as a `filter`), and a
  `declarations` payload annotates an existing view. Nothing is deployed.

### Reading Unity Catalog alone (`deployment: databricks_workspace`)

`semantic.deployment: databricks_workspace` (#1364) reads the catalog from Unity
Catalog, with no repository file: every Metric View the source allowlist's scopes
hold, listed with `tables.list` per scope and read back with `tables.get` (its
`view_definition`), each read-back validated by the reader that reads a file.
Both are REST metadata reads that wake no SQL warehouse. It is the Databricks
counterpart of `snowflake_account` (below), and like it is read by `explore` only:
`explore semantic list`, `values` and `query`, and `explore relationships` and
`explore map` with `--use-hosted-semantic-layer`, which folds the views' joins
and `rely` keys in on the tables they join.

```yaml
connector: databricks
databricks:
  warehouse: <warehouse id>
  catalogs: [analytics.metrics, analytics.marts]  # the views, and their source tables
semantic:
  vendor: databricks
  deployment: databricks_workspace   # opt-in only; never a fallback for empty files
```

The two differences from dbt Cloud are `snowflake_account`'s, and each is stated
on every result:

1. **Execution stays with Dex.** Dex renders `SELECT ... MEASURE(...) FROM <view>
   GROUP BY ALL` and runs it through its own Databricks connector: the result says
   `execution: dex`, and the cost guard (priced from the base tables the request
   reaches), the source allowlist (a base table outside it is refused, not
   under-priced) and the PII gate apply unchanged. Only the catalog source
   changes.
2. **There is no reviewed definition to hold the deployment to.** Under `local` a
   governed query answers with the repository's definition or not at all. Here
   Unity Catalog is the source of truth. Every `list`, `values` and `query` result
   carries a warning that its definitions were read from Unity Catalog and not
   checked against a reviewed file, and says so structurally (`source: account`
   on the catalog, `definition_source: account` on a query or values result: the
   value `snowflake_account` uses too, so a host checks one value whatever the
   vendor).

What else differs from `local`:

- **Each view is named by its Unity Catalog name**, which Unity Catalog stores
  lower-cased; tokens are `<view>.<field>` and `<view>.<measure>`, matched
  ignoring case.
- **Files are optional, and a file is never silently passed over.** Configured
  `semantic.databricks.files` keep serving `maintain`, `transform`,
  `--use-project` and `--local`, which switches one command back to the files and
  holds the deployment to them (#1363). A deployed view a configured file
  describes (by its stem) carries `repository_file` in `coverage`, and a note on
  each query or values result says it was not checked against that file.
- **`coverage`** names every view the listing found: `full`; `limited` where the
  reader refused elements of the read-back (named, and absent from the catalog);
  or `refused` (the read-back was refused to this identity, the view is browsable
  without its definition, it did not validate, another spec version included, or
  the name is held in two allowlisted scopes, naming both and `--scope`). An
  empty scope is an empty catalog that says so.
- **The PII gate runs after the free read-back.** A token can only be resolved
  against the deployed definitions, so a refused `values` or `query` has made the
  two REST reads and opened no SQL session. `query` and `values` read back only
  the view their tokens name.
- **`maintain` and `transform` read no workspace layer**, as with dbt Cloud. With
  no file configured, each says so rather than reporting a clean layer, and
  `semantic databricks define|update|plan` refuses a path no file configures.
- **`--deployed` changes nothing** (the catalog already is the deployed one),
  and `--api` is refused: there is no vendor execution to switch to.
- **The extras are `[metric-views]` and `[databricks]`**; the shipped wrapper
  takes both from the config.

What Dex accepts, checks, maps and declines to claim, rule by rule, is in
[Databricks Metric View compatibility](databricks-metric-views-compatibility.md).

## Snowflake Semantic Views (`vendor: snowflake`)

Snowflake [Semantic Views](https://docs.snowflake.com/en/user-guide/views-semantic/overview)
define a semantic layer as YAML: logical tables on base tables, with primary and
unique keys, dimensions, time dimensions, facts and metrics, plus relationships
and view-level metrics. Dex reads the configured Semantic View YAML files from the
repository statically, validated by its own port of Snowflake's specification and
validation rules, qualified against Snowflake's own `verify_only` check. Reading
the layer opens no Snowflake connection, never deploys anything, and writes no
file; a governed `query` or `values`, and `list --deployed`, read the views
deployed from those files through the Snowflake connector. To read the account's
views with no file at all, set `semantic.deployment: snowflake_account` (see
[Reading the account alone](#reading-the-account-alone-deployment-snowflake_account)).

```yaml
semantic:
  vendor: snowflake
  snowflake:
    files:                       # exact paths, relative to the repository root
      - semantic/views/sales.yaml
```

- **The file is the YAML document** `SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML` takes
  and `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` returns, so a repository file and a
  deployed view compare like for like. The view is named by its `name`; a file
  stem that disagrees warns. A `.sql` file (`CREATE SEMANTIC VIEW`) and a legacy
  Cortex Analyst semantic model are refused by name.
- **`files` is an exact allowlist**, like `semantic.ossie.files`: no globs, no
  absolute paths, no `..`, no duplicates; `.yaml` or `.yml`.
- **The `[semantic-views]` extra** is the dialect engine (`exmergo-dex-core[sql]`),
  which every connector extra carries; without it, selecting the vendor refuses by
  name with `reason: prerequisite`. `snowflake:` at the top level of the file is
  the warehouse connector's target, a different section.
- **Every name carries its view.** A logical table is the semantic model
  `view.table`, a member `view.table.member`, a view-level metric `view.metric`.
  Inside the view, the name is the one `SEMANTIC_VIEW(...)` takes.
- **Entities are mapped.** A single-column primary key is a primary entity, and a
  relationship referencing it a foreign declaration. Every primary and unique
  key, composite ones included, and every key-equality relationship with its
  arity, reaches exploration with `--use-project` at confidence 1.0.
- **Facts are dimension rows that never group**: `vendor_params.kind: fact`,
  `groupable: false`. A metric that is one aggregate is a measure and a `simple`
  metric, one metric over another a `ratio`, anything else `derived`.
  `sample_values` are counted and never surfaced. Window metrics, `NON ADDITIVE
  BY`, ASOF and range relationships, LOD, filters, `variables` and the Cortex
  Analyst keys are carried and named rather than modelled.
- **`query` and `values` are governed, Dex renders and Snowflake executes**
  (#1290). Dex renders `SELECT * FROM SEMANTIC_VIEW(<deployed view> DIMENSIONS
  ... METRICS ... [WHERE ...])` from the catalog and runs it through its own
  Snowflake connector under the cost guard (`execution: dex`); every other
  connector is refused by name. Tokens are the catalog's (`sales.orders.revenue`,
  `sales.revenue_per_customer`), and every token of one query names one view.
  The order is the safety contract:
  1. translation, with every refusal a request earns on its own: facts beside
     metrics, facts beside dimensions (Snowflake's 2026_07 behaviour change, in
     force on the dogfood account: "Querying FACTS with DIMENSIONS in a semantic
     view is not supported"), a private member, a window, level-of-detail or `using_relationships` member,
     a view declaring `variables`, a dimension the metric's table does not reach
     many-to-one (Snowflake's own `Invalid dimension specified`), a grain on a
     dimension that is not temporal, a bare `--grain` (there is no
     `metric_time`), and a `--where` naming a metric or a private member;
  2. the PII request-gate, through the catalog's lineage, on every grouped
     member, every member `--where` names, the dimension a grain buckets, and
     every input of a metric that returns one of its values (`MAX`, `MIN`,
     `ANY_VALUE`, `LISTAGG`, ...);
  3. the deployed view, located with a warehouse-free `SHOW SEMANTIC VIEWS` over the
     source allowlist (a view defined only in the repository is refused, since
     Dex never deploys one; one name in two allowlisted schemas is refused,
     and `--scope` narrows it) and read back with
     `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW`, which Snowflake answers from its
     cloud-services layer without resuming a warehouse. Every member the query
     names, every metric they read, and the base tables, keys and relationships
     of the tables they reach are held to the repository's file: kind,
     expression, access modifier, `non_additive_dimensions` and
     `using_relationships`. A difference refuses the query before it runs,
     naming the member and the field. What Snowflake does on the way back
     (upper-cased names, `access_modifier` written out, a re-inferred
     `data_type`, empty `synonyms` and `description`) is not a difference;
  4. the render, against the deployed view's own name, as text: sqlglot parses
     the clause but would move `METRICS` ahead of `DIMENSIONS` if it wrote it;
  5. the governed spine: SELECT-only, the relation pre-check, the cost
     handshake, Dex's connector, the columnar cap. Snowflake keeps no bytes for
     a semantic view, so the statement is priced from the base tables the
     rendered members reach, and a query reaching a base table outside the
     source allowlist (or a narrowed `--scope`) is refused by name rather than
     quoted as nothing.

  A grain-suffixed token (`sales.orders.order_date__month`) renders as
  `DATE_TRUNC('month', orders.order_date)`, at `second` through `year`.
  `--where` is a Snowflake predicate over `view.table.member` or `table.member`
  dimensions and facts, with no subquery, aggregate, window or placeholder, and
  a clause Dex cannot read is refused rather than screened by half. A query of
  facts alone names no metric: `query --group-by sales.orders.total_price`.
  `--order-by` takes the query's own tokens (`-` for descending). `values`
  renders a `DIMENSIONS`-only clause, or one carrying `--metric`, which
  `scoped_to` names; a fact has no values to list. Window metrics, `variables`,
  LOD, `using_relationships`, the standard-SQL form (`AGG(metric) FROM sv`),
  Cortex Analyst and a query spanning views are not rendered in this release.
- **`list --deployed` reads the views deployed from the files** instead of the
  files, explicitly: a plain `list` never contacts Snowflake. Each configured
  view is located and read back the same way; the catalog says `source:
  deployed`, and `coverage` names, per view, where it is deployed and whether it
  was read `full`, `limited` (a member the repository makes private and this
  role could not read back) or `refused` (not deployed, ambiguous, or unreadable
  by this role), so a partial read is never presented as the layer. A name the
  repository also has keeps the repository's spelling. On the dogfood account a
  role holding only SELECT on the view read every private member back, so
  `limited` guards a behaviour Snowflake does not show today.
- **The repository against the deployment is not drift.** `maintain` compares
  the repository's files with the baseline it accepted, never with the account.
  The deployed comparison is the query's precondition (it refuses), and
  `list --deployed` is how to look at the account's copy; neither writes a
  baseline, and a deployed view that differs from its file is reported where it
  is used, not as a drift finding.
- **`maintain` reads the fingerprint**: definition drift on `maintain semantic`
  (a changed primary key is `declaration_changed` on `grain`), and each key and
  relationship arity measured by `maintain grain`, worded as the view's claim.
  A view read back from Snowflake fingerprints as the file it came from.
  `maintain schema` holds each view to the columns and types Dex captured
  (`declared_column_missing`, `declared_relation_missing`,
  `declared_type_conflict`, `declared_dependency_dropped`), and `maintain
  reconcile` cuts the removals out of the files as a `semantic snowflake update`
  plan (#1293).
- **Authoring is `semantic snowflake define|update|plan`** (#1292): whole
  configured files through a stored plan, validated by the same port with three
  read-time warnings refused on write (an unknown key, `access_modifier` on a
  dimension, a qualified read naming no member), each logical table and derived
  metric classified, never deployed. A declared dbt mart derives a logical table,
  spliced into the file whose tables its foreign keys reference, and a
  `declarations` payload annotates a table in place.
- **What this release does not do.** It reads and authors the Semantic View YAML
  specification only: a `CREATE SEMANTIC VIEW` DDL file and a
  `dbt_semantic_view` model are refused by name (#1298), and there is no bridge
  to or from Ossie (#1297). It never deploys, replaces or drops a view; applying
  a plan writes the file and stops, so a maintainer deploys it (after
  `verify_only`). It runs no Cortex Analyst or natural-language request. A
  governed query renders the `SEMANTIC_VIEW` clause only, not the standard-SQL
  form, over one view, and refuses window metrics, `variables`, level-of-detail
  and `using_relationships` members by name. Window metrics, `NON ADDITIVE BY`,
  ASOF and range relationships, filters, `variables` and the Cortex Analyst keys
  are carried in the catalog and named rather than modelled, and
  `sample_values` is counted, never surfaced.

### Reading the account alone (`deployment: snowflake_account`)

`semantic.deployment: snowflake_account` (#1357) reads the catalog from the
account, with no repository file: every semantic view the source allowlist's
scopes hold, listed with a warehouse-free `SHOW SEMANTIC VIEWS` per scope and read
back with `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW`, each read-back validated by the
reader that reads a file. It is the Snowflake counterpart of `dbt_cloud`, and like
it is read by `explore` only: `explore semantic list`, `values` and `query`, and
`explore relationships` and `explore map` with `--use-hosted-semantic-layer`,
which folds the views' keys and relationships in on the base tables they join.

```yaml
semantic:
  vendor: snowflake
  deployment: snowflake_account   # opt-in only; never a fallback for empty files
snowflake:
  warehouse: ANALYTICS_WH
  databases: [ANALYTICS.SEMANTIC, ANALYTICS.MARTS]  # the views, and their base tables
```

Two differences from dbt Cloud, each stated on every result:

1. **Execution stays with Dex.** dbt Cloud runs a hosted query, so no cost guard
   can apply. Here Dex still renders `SEMANTIC_VIEW(...)` and runs it through its
   own Snowflake connector: the result says `execution: dex`, and the cost guard,
   the source allowlist (a base table outside it is refused, not under-priced)
   and the PII gate apply unchanged. Only the catalog source changes.
2. **There is no reviewed definition to hold the deployment to.** Under `local` a
   governed query answers with the repository's definition or not at all. Here
   the deployed definition is the only one, so the trust reverses: the account is
   the source of truth. Every `list`, `values` and `query` result carries a
   warning that its definitions were read from the account and not checked
   against a reviewed file, and says so structurally (`source: account` on the
   catalog, `definition_source: account` on a query or values result).

What else differs from `local`:

- **Files are optional, and a file is never silently passed over.** As a local
  dbt project sits beside `dbt_cloud`, configured `semantic.snowflake.files` keep
  serving `maintain`, `transform`, `--use-project` and `--local`, which switches
  one command back to the files and holds the deployment to them. A deployed view
  a configured file describes carries `repository_file` in `coverage`, a note on
  each query or values result saying it was not checked against that file, and
  the file's spelling. Any other name keeps Snowflake's (an unquoted name comes
  back upper-cased); tokens match ignoring case either way.
- **`coverage`** names every view SHOW listed: `full`; `limited` where the
  read-back reads a member it does not carry (a private member this role cannot
  read back, or a base column only the warehouse can vouch for), and a query
  relying on one is refused; or `refused` (the read-back was refused, did not
  validate, or the name is held in two allowlisted scopes, naming both and
  `--scope`). An empty scope is an empty catalog that says so.
- **The PII gate runs after the free read-back.** A token can only be resolved
  against the account's definitions, so a refused `values` or `query` has sent
  SHOW and the read-back (cloud services, no warehouse) and nothing billed.
  `query` and `values` read back only the view their tokens name.
- **`maintain` and `transform` read no account layer**, as with dbt Cloud. With
  no file configured, each says so rather than reporting a clean layer, and
  `semantic snowflake define|update|plan` refuses a path no file configures.
- **`--deployed` changes nothing** (the catalog already is the deployed one),
  and `--api` is refused: there is no vendor execution to switch to.

What Dex accepts, checks, maps and declines to claim, rule by rule, is in
[Snowflake Semantic View compatibility](snowflake-semantic-views-compatibility.md).

## Internal architecture

The semantic surface is split into dependency-directed layers. The package root
only re-exports names, so importing the hosted backend cannot pull in MetricFlow or
a SQL dialect as a side effect.

- `semantic_catalog` is the neutral domain: semantic objects, graph operations,
  search, scoping, physical-column resolution and entity joins. It has no explore,
  backend or dbt dependency.
- `explore.semantic.catalog` composes a neutral view with a backend descriptor and
  keeps response-only state such as `scoped_to`, `searched_for` and `elided` out
  of the neutral domain model.
- `explore.semantic.policy` owns the decisions that must agree across backends:
  PII adjudication, grain validation, values resolution and columnar limits. A
  backend supplies evidence and a filter-dialect reader, not a second policy.
- `explore.semantic.backend` owns backend identity, capabilities, cost posture and
  selection. Hosted catalog decoding, hosted GraphQL transport and local
  MetricFlow loading are leaf modules behind their respective backend
  orchestrators.
- `dbt_semantic` reads the compiled semantic manifest and optionally asks
  MetricFlow to resolve queryable paths. The general dbt project module delegates
  that work rather than owning the resolver.

`BackendDescriptor` is the single declaration of a backend's name, vendor,
deployment, execution owner, catalog gaps, dimension scope and hosted cost
warning. Test doubles may still expose the individual attributes, but application
code consumes the descriptor. `execution` remains the fact from which cost posture
is derived.

## Writing a third backend: the conformance contract

`SemanticBackend` is a Protocol, and a Protocol asserts nothing. Two backends can
each be internally consistent and disagree with each other about one identical
layer, which is what the two shipped ones did: 45 dimension rows against 65, a
metric reporting 6 groupable dimensions where 11 were queryable, and an entity
reported `primary` by one and `foreign` by the other. Some of that was genuine
asymmetry that should be declared, and some was a bug, and nothing in either
payload told them apart.

`exmergo_dex_core.explore.semantic.conformance` is the executable version of the
rules stated on the protocol, shipped so a backend living outside this
distribution can run it:

```python
from exmergo_dex_core.explore.semantic.conformance import (
    REFERENCE_LAYER,
    SemanticBackendContract,
    SemanticCatalogContract,
)


class TestMyBackend(SemanticBackendContract, SemanticCatalogContract):
    def make_backend(self):
        return MyBackend(...)

    def make_reference_backend(self):
        return MyBackend(seeded_with=REFERENCE_LAYER)
```

```
pip install "exmergo-dex-core[semantic-conformance]"
```

That extra is pytest and nothing else: the contract
reaches neither the dialect engine nor a warehouse client, and it needs neither
semantic extra, because the reference layer is data in the module. A packaging test
holds that floor, since the cheapest way for it to grow is for one assertion to
start reaching something heavier.

**Two classes, because a backend is a source rather than a sink.** Nothing in the
suite can put a layer into a vendor's deployment, so `SemanticBackendContract`
asserts what holds of any catalog and needs only a backend that answers, while
`SemanticCatalogContract` asserts content and takes one answering
`REFERENCE_LAYER`. That layer is a small neutral description of two semantic
models joined by a shared entity whose key is spelled differently on each side,
three measure shapes, a time and a categorical dimension, a filtered metric, a
ratio, a PII-shaped dimension, and a label and description on everything. Every
element is reachable from some metric, so a backend that reads a layer metric by
metric is not failed for the fixture's shape. `reference_dbt_manifest()` renders it
in dbt's compiled form for a format that reads that; MetricFlow's own resolver
accepts it and resolves exactly the groupable token sets the description declares.

**The assertion worth the most is the one about silence.** For every field the
reference layer declares, a backend either answers it on some element or names it
in `catalog_gaps`. Undeclared silence fails. That is what turns the next divergence
into a stated asymmetry a caller can branch on, or a failing test, rather than a
surprise in the field: an absent field and a declared-gap field are
indistinguishable to a consumer, so "the hosted API has no entity labels" reads as
"this project labelled no entities" and the reader stops looking.

The rest, in short: the four provenance axes and `execution` in particular; a
repeatable read; `dimension_scope` as a promise rather than a label, so
`queryable_paths` means every groupable token has a row of its own; referential
integrity across the five lists; an entity's `type` derived from its declarations
rather than copied from one of them; a ratio's two sides resolving to something the
same payload describes; a `time_axis` that names a time column of a measure the
metric actually reads; a payload that serializes, states its shape, and never
carries the PII gate's own column lookup; caps that count what they cut and leave
the catalog they were given alone; `filter_refs` answering or declining without
raising; and a values request for a PII-flagged dimension refused.

### The source, as distinct from the backend

A backend answers a catalog at runtime. A **semantic source** is what supplies
the layer it answers from, and for a file-backed one that is a different set of
promises: what the documents declare, what a drift baseline reduces them to, and
what construction may and may not do. Those live in
`exmergo_dex_core.semantic_source_conformance`, under the same
`[semantic-conformance]` extra:

```python
from exmergo_dex_core.semantic_source_conformance import (
    SemanticCatalogSourceContract,
    SemanticDeclarationContract,
    SemanticFingerprintContract,
    SemanticSourceFactoryContract,
)


class TestMySource(
    SemanticSourceFactoryContract,
    SemanticDeclarationContract,
    SemanticFingerprintContract,
    SemanticCatalogSourceContract,
):
    def build_source(self, context): ...
    def empty_source_context(self): ...
    def a_source_declaring_a_unique_key(self): ...
```

Four contracts because a source may legitimately answer only some of them, and
declining one is an answer rather than a shortfall: a source with no drift
fingerprint is complete, and `maintain` reports the absence itself.

The assertions are the same ones the project contracts in
`exmergo_dex_core.adapters.conformance` run, extracted rather than copied, and
those contracts compose these. A project format and a semantic source make the
same promises about a layer through differently named methods, and one behaviour
asserted in two places is one behaviour that can disagree with itself. dex binds
Ossie to all four in `tests/ossie/test_conformance.py` and dbt reaches the same
assertions through its project binding.

**A semantic source is never a project**, and the contracts are structured so
that satisfying these buys none of the project tiers. A transformation project
owns a model graph, compilation, targets, and a write surface;
`SemanticCatalogSource` and `SemanticSnapshotSource` in
`exmergo_dex_core.semantic_source` are one method each and inherit nothing from
`ExploreProject`.

dex binds its dbt backends to the runtime contract in
`tests/explore/test_semantic_conformance.py`, three times: `--local` with
MetricFlow resolving the join graph, `--local` with no resolver (the declared
single-hop read), and `--api` against a transport reproducing the dbt Cloud API's
real asymmetries. A fourth test compares those two directly on the same layer,
which is the thing the per-backend assertions cannot catch. The native Ossie
backend is bound to the same runtime contract in
`tests/ossie/test_conformance.py`, and the SLayer layer to both runtime contracts
in `tests/slayer_vendor/test_reader.py`, the catalog one against
`REFERENCE_LAYER` seeded as SLayer model files.

## The asymmetry at a glance
| | Local (`--local`) | Hosted (`--api`) | Native Ossie (`vendor: ossie`) | SLayer (`vendor: slayer`) | Cube (`vendor: cube`) | Databricks Metric Views (`vendor: databricks`) | Snowflake Semantic Views (`vendor: snowflake`) | Snowflake account (`vendor: snowflake`, `deployment: snowflake_account`) | Databricks workspace (`vendor: databricks`, `deployment: databricks_workspace`) | Cube executes (`vendor: cube`, `--api`; the `cube_cloud` default) |
|---|---|---|---|---|---|---|---|---| --- | --- |
| `execution` reported | `dex` | `vendor` | `dex` | `dex` | `dex` | `dex` | `dex` | `dex` | `dex` | `vendor` |
| Renders the SQL | dex, via MetricFlow `explain()` | dbt Cloud | nothing to render: the format defines no query runtime | SLayer, as a dry run over the model files dex validated, in the connector's dialect | a Cube server, over `/v1/sql`, which plans without executing; Dex holds every named member to its `/v1/meta` first | dex, from the catalog, as `SELECT ... MEASURE(...) FROM <deployed view> GROUP BY ALL`; the deployed view is found by its file's stem, and every member it relies on is first held to the repository's file, read back with Unity Catalog's `tables.get` | dex, from the catalog, as a `SEMANTIC_VIEW(...)` clause over the deployed view; every member it relies on is first held to the repository's file, read back with `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` | dex, from the catalog read off the account, as a `SEMANTIC_VIEW(...)` clause over that view; held to nothing, since the deployed definition is the only one, and every result says so | dex, from the catalog read off Unity Catalog, as `SELECT ... MEASURE(...) FROM <view> GROUP BY ALL`; held to nothing, since the deployed definition is the only one, and every result says so | the Cube server, inside `/v1/load`; dex sees no SQL |
| Executes the SQL | dex, through the active connector | dbt Cloud, server-side | nothing executes: `query` and `values` refuse | dex, through the active connector | dex, through the active connector, in a UTC session | dex, through the Databricks connector, under `STATEMENT_TIMEOUT` (any other connector is refused by name) | dex, through the Snowflake connector (any other connector is refused by name) | dex, through the Snowflake connector (any other connector is refused by name) | dex, through the Databricks connector, under `STATEMENT_TIMEOUT` (any other connector is refused by name) | the Cube server (Core or Cloud), under its own warehouse connection |
| Needs a local dbt project | yes | no | no, and it never reads one | no, and it never reads one | no, and it never reads one | no, and it never reads one | no, and it never reads one | no, and it never reads one | no, and it never reads one | no, and it never reads one |
| Cost guard ([`cost-controls.md`](cost-controls.md)) | the full handshake, ceiling enforced by dex | unavailable: dbt Cloud's own limits, warned on every result | not applicable: reading the layer spends nothing | the full handshake, ceiling enforced by dex | the full handshake, ceiling enforced by dex | applies to `query` and `values`, priced from the base tables the request reaches (Databricks keeps no size for a Metric View); `list` spends nothing, and `list --deployed` and the deployed read are Unity Catalog REST reads that wake no warehouse | applies to `query` and `values`, priced from the base tables the rendered members reach (Snowflake keeps no bytes for a semantic view); `list` spends nothing, and `list --deployed` and the deployed read are warehouse-free metadata reads, served by cloud services | applies to `query` and `values` exactly as under `local`, priced from the base tables; `list` and the read-back are warehouse-free metadata reads, served by cloud services | applies to `query` and `values` exactly as under `local`, priced from the base tables; `list` and the read-back are Unity Catalog REST reads that wake no warehouse | unavailable: Cube has no API that prices a query, warned on every result |
| PII gate | `.dex/` cache flags on the resolved physical column, name heuristic as the floor | layer metadata, fetched per metric and unioned, plus a name heuristic | `.dex/` cache flags on the directly linked column, name heuristic where a field carries none | `.dex/` cache flags on the column behind each grouped and filtered dimension, joined filter columns included, name heuristic as the floor | `.dex/` cache flags on the column behind each grouped and filtered member, view members through their cube's column, name heuristic as the floor | `.dex/` cache flags on the column behind each field, joined fields through the joined table's column, and the columns a value-returning measure (`MAX`, `ANY_VALUE`, ...) reads, name heuristic as the floor; `values` gates before the connector check | `.dex/` cache flags on the column behind each dimension and fact, a computed one through the base columns behind its members, and the inputs of a metric returning one of its values (`MAX`, `ANY_VALUE`, ...), name heuristic as the floor | as under `local`, through the lineage of the read-back; it runs after the free read-back, since a token resolves only against the account's definitions | as under `local`, through the lineage of the read-back; it runs after the free read-back, since a token resolves only against the deployed definitions | the model's own `meta: {pii: true}`, then `.dex/` cache flags on the column the repository's files resolve the member to, name heuristic as the floor |
| When only the floor ran | disclosed on the result, naming the unprofiled relations | disclosed on the result, naming the dimensions the layer said nothing about | disclosed per field, naming which of the four no-column cases applies | disclosed on the result, naming the unprofiled relations | disclosed on the result, naming the unprofiled relations | disclosed on the result, naming the base tables with no profile | disclosed on the result, naming the base tables with no profile | disclosed on the result, naming the base tables with no profile | disclosed on the result, naming the base tables with no profile | disclosed on the result, naming the members only the heuristic screened |
| Namespace mismatch | refused before spend, against the connection's own inventory | dbt Cloud resolves its own relations | a source dex cannot address as one whole relation is opaque and links nothing | refused before spend, against the connection's own inventory, naming the model's `sql_table` | refused before spend, against the connection's own inventory; a relation no cube in the repository sits on is refused first | a source that is not one fully qualified relation for the connector links nothing, with a note | a `base_table` that is not one fully qualified relation for the connector links nothing, with a note | a base table outside the source allowlist (or `--scope`) is refused before spend; a view name held in two allowlisted scopes is refused, naming both | a base table outside the source allowlist (or `--scope`) is refused before spend; a view name held in two allowlisted scopes is refused, naming both | Cube resolves its own relations; on a Core the model is first held to the repository's files |
| Credentials | the connector's, never in context | a dbt Cloud service token, never in context | the connector's, and only where a later command touches the warehouse | the connector's, never in context; SLayer reads none | the connector's, never in context and never handed to Cube; a JWT minted per request from `CUBEJS_API_SECRET`, never in context | none for `list`; `query`, `values` and `list --deployed` use the Databricks connector's own discovery | none for `list`; `query`, `values` and `list --deployed` use the Snowflake connector's own discovery | the Snowflake connector's own discovery, for `list` too; never in context | the Databricks connector's own discovery, for `list` too; never in context | none of the warehouse's: Cube holds them. A Core takes a JWT minted from `CUBEJS_API_SECRET`; Cube Cloud takes `CUBE_API_TOKEN`; never in context |
| Host-supplied credential | `ConnectionSource` (the connector's) | `SemanticSource` (the service token) | none: the layer is files in this repository, and supplying one is refused by name | `ConnectionSource` (the connector's); a `SemanticSource` is refused by name, since the layer is files in this repository | none: the layer is files in this repository; a `SemanticSource` is refused by name | none: the layer is files in this repository; a `SemanticSource` is refused by name | none: the layer is files in this repository; a `SemanticSource` is refused by name | `ConnectionSource` (the connector's); a `SemanticSource` is refused by name | `ConnectionSource` (the connector's); a `SemanticSource` is refused by name | `SemanticSource` (the Cube Cloud token) under `cube_cloud`; refused on a Core |
| Entity labels on `list` | yes, from the compiled manifest | no: the API's `Entity` type has none, declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no: an entity is a table's primary key, which has no label, declared in `unavailable` | no: declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` |
| Entity descriptions on `list` | no: not authorable from a dbt project (see above), so the field is structurally absent here | a description at most, never a label: the API supplies one where it has one | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` | no: declared in `unavailable` | no: declared in `unavailable` | no entities at all, declared in `unavailable` | no entities at all, declared in `unavailable` |
| Semantic model metadata on `list` | label, description, `model_ref`, default time dimension | name only: the API's `SemanticModel` type carries nothing else | name, label, description and `relation`; no `model_ref` and no default time dimension | name, description, `relation` and default time dimension; no label, `model_ref` or primary entity | name, label (`title`), description, `relation` and default time dimension (a cube's only time dimension); no `model_ref` or primary entity | name (the file's stem), description (`comment`) and `relation`; no label, `model_ref`, default time dimension or primary entity | name (`view.table`), description, `relation` and primary entity; no label, `model_ref` or default time dimension | name (`view.table`), description, `relation` and primary entity, as read back | name (the Unity Catalog name), description (`comment`) and `relation`, as read back | on a Core, the files' (as `vendor: cube`); on Cube Cloud, name, label (`title`), description and default time dimension from `/v1/meta` |
| Physical relation on a semantic model | yes, from `node_relation` | no: declared in `unavailable`, so a hosted catalog cannot say which table a metric reads | yes, where the dataset source is one relation this connector can address | yes, where `sql_table` is fully qualified for the connector | yes, from `sql_table`, or a `sql` that is a plain projection of one table; never on a view | yes, from a fully qualified `source`, or a query that is a plain projection of one table | yes, from `base_table`, or a `definition` query that is a plain projection of one table | yes, from the read-back's `base_table` | yes, from the read-back's `source` | on a Core, the files'; on Cube Cloud no: `/v1/meta` carries no `sql_table`, declared in `unavailable` |
| Physical column on an element | yes, on dimensions, entity declarations and measures | yes, from the API's `expr`, on all three | on a dimension only, and only for an unquoted bare identifier | on a dimension only; none for an expression or a quoted identifier | on dimensions and measures, traced through `{references}` and a `sql` cube's projection; none for an expression or a quoted identifier | on dimensions and measures over the view's own source, traced through `source.` and earlier fields; a joined field's column reaches the PII gate only | on dimensions, facts and measures over the table's own base table, followed through the members they read; none for a computed one | as under `local`, over the read-back | as under `local`, over the read-back | on a Core, the files'; on Cube Cloud no, declared in `unavailable` |
| A measure's column | resolved from the expression the author wrote, so a plain `count` carries its column | resolved from the expression dbt compiled, so a plain `count` is a `CASE WHEN` and carries none | no measures at all, declared in `unavailable` | no measures at all, declared in `unavailable` | resolved from the authored `sql`, so `sum` over `{CUBE}.amount` carries `amount`, and a `count` with no `sql` carries none | resolved from the authored `expr`, so `SUM(amount)` carries `amount` and `COUNT(1)` carries none | resolved from the authored `expr`, followed through the fact it aggregates, so `SUM(orders.amount)` carries `amount` | as under `local`, over the read-back's `expr` | as under `local`, over the read-back's `expr` | on a Core, the files'; on Cube Cloud none, and no `expr`, declared in `unavailable` |
| `dimension_scope` | `queryable_paths` with the `[semantic]` extra, `declarations` without it (declared, with a note) | `queryable_paths`: one row per groupable token, join-resolved | `declarations`, always: the format states no join graph to resolve through | `declarations`, always: a metric groups by its own model's columns | `declarations`, always: a metric groups by its cube's dimensions and those its joins reach | `declarations`, always: a metric groups by its own view's fields | `declarations`, always: a metric groups by its own table's dimensions and those its relationships reach many-to-one | `declarations`, always | `declarations`, always | `declarations`, always |
| Join graph resolved | by MetricFlow, where the `[semantic]` extra is installed | by the API, always | not resolved: joins are explicit relationships rather than a graph a planner walks | by SLayer at render time, for a filter's dotted columns only; a group-by stays on the root model | walked in declared direction for a metric's groupable list; planned by the Cube server at render time | not walked: a view is a star from its source, and a join to another view's source is that view | walked many-to-one for a metric's groupable list; ASOF and range relationships are carried, not walked | walked many-to-one, as under `local` | not walked, as under `local` | planned by the Cube server; on Cube Cloud a metric's groupable list walks the joins `/v1/meta` declares |
| `--grain` validated against | the grains the project declares for the metric | the grains the layer reports for the metric | not applicable: `query` refuses, and the format carries no grain vocabulary | SLayer's built-in grains, applied to the model's `default_time_dimension` | each time dimension's built-in and custom granularities, applied to the time dimension the query groups by | no `metric_time`, so a bare `--grain` is refused; a grain is written on a field formatted `date` or `date_time` (`orders.order_date__month`) and rendered as `DATE_TRUNC` | no `metric_time`, so a bare `--grain` is refused; a grain is written on a temporal dimension (`orders.order_date__month`) and rendered as `DATE_TRUNC` | as under `local` | as under `local` | each time dimension's built-in and custom granularities |
| `values` renders with | MetricFlow's own distinct-values query, executed here under the full handshake | `createDimensionValuesQuery`, executed by dbt Cloud | refused: no distinct-values API. Profile the relation the dimension names instead | SLayer's dimension-only query, no measure, executed here under the full handshake | Cube's dimension-only query over `/v1/sql`, executed here under the full handshake | a fields-only `SELECT ... GROUP BY ALL` over the deployed view, executed here under the full handshake | a `DIMENSIONS`-only `SEMANTIC_VIEW(...)` clause, executed here under the full handshake | a `DIMENSIONS`-only `SEMANTIC_VIEW(...)` clause, executed here under the full handshake | a fields-only `SELECT ... GROUP BY ALL` over the deployed view, executed here under the full handshake | Cube's dimension-only query over `/v1/load`, executed by Cube |
| `values` on a joined dimension | escalated to a metric that reaches it, and said so | escalated the same way, for the same refusal | refused for the same reason | not applicable: a dimension is a column of its own model; `--metric` scopes it to a metric's model | Cube plans the join from the dimension's cube; `--metric` adds that measure and names it in `scoped_to` | answered directly, since a joined field is a field of the view; `--metric` adds that measure and names it in `scoped_to` | answered directly, since the clause joins it; `--metric` adds that metric and names it in `scoped_to` | answered directly, as under `local` | answered directly, as under `local` | as under the render path: Cube plans it; `--metric` adds that measure |
| Catalog completeness | the layer as the project declares it | reached metric by metric, so an element no metric draws on is absent | every configured document in full, whether or not a metric reads it | every configured model file in full, with a refused file named in `notes` | every configured plain-YAML file in full; compiled-only files and elements named in `compiled_only` | every configured file in full, with a refused view or element named in `notes` | every configured file in full, with a refused view or element named in `notes` | every semantic view the allowlist's scopes hold, each with per-view `coverage` (`full`, `limited`, `refused`); a refused view is not in the catalog and is named | every Metric View the allowlist's scopes hold, each with per-view `coverage` (`full`, `limited`, `refused`); a refused view is not in the catalog and is named | on a Core, the files'; on Cube Cloud what the deployment exposes, compiled JS, Jinja and `extends` included, primary keys and `public: false` members not |
| Where `list` reads from | the project seam, so a non-dbt format needs no new parser | the dbt Cloud GraphQL API, one round trip | the configured documents in this repository, through the semantic-source seam | the configured model files in this repository, through the semantic-source seam | the configured model files in this repository, through the semantic-source seam | the configured Metric View files in this repository, through the semantic-source seam; with `--deployed`, the views deployed from them, with per-view `coverage` | the configured Semantic View files in this repository, through the semantic-source seam; with `--deployed`, the views deployed from them, with per-view `coverage` | the account: `SHOW SEMANTIC VIEWS` per allowlisted scope, then `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` per view; a configured file describing a view is named on it, never compared | Unity Catalog: `tables.list` per allowlisted scope, then `tables.get` per view; a configured file describing a view is named on it, never compared | on a Core, the configured files; on Cube Cloud, `/v1/meta?extended`, one round trip, said on every result not to be checked against the files |
| Extra | `[semantic]` (query); none for `list` | `[semantic-api]` | `[ossie]`; `[sql]` for expression syntax | `[slayer]`, pinned to one SLayer release | `[cube]` (the dialect engine; no Cube package), plus `[semantic-api]` to query | `[metric-views]` (the dialect engine; no Databricks package) | `[semantic-views]` (the dialect engine; no Snowflake package) | `[semantic-views]` plus `[snowflake]` | `[metric-views]` plus `[databricks]` | `[cube]` plus `[semantic-api]` |
| Held to the conformance contract | yes, in both resolver states | yes, against a transport with the API's own asymmetries | yes, plus the four semantic-source contracts | yes, both runtime contracts, against a SLayer rendering of the reference layer | yes, both runtime contracts and the four semantic-source contracts, against a Cube rendering of the reference layer | yes, both runtime contracts and the four semantic-source contracts, against a Metric View rendering of the reference layer | yes, both runtime contracts and the four semantic-source contracts, against a Semantic View rendering of the reference layer | yes, the backend contract over a seeded account read, and the factory contract for a source with no file | yes, the backend contract over a seeded Unity Catalog read, and the factory contract for a source with no file | yes, the backend contract on both deployments and the catalog contract on Cube Cloud, against a Cube rendering of the reference layer |

## Population prose in local catalogs

Ossie, SLayer and Cube catalogs, and the local dbt catalog
(`explore semantic list --local`, read from `target/semantic_manifest.json`),
omit Dex-generated population sentences in every result mode, including sentences
in existing files and compiled artifacts, with no rebuild. Catalog reads are
connectionless and cannot establish that population values are safe. The authored
description prefix is preserved when the generated suffix matches its structured
`dex.population` metadata. A stale or malformed suffix causes the description to
be withheld with a value-free note. This happens before catalog search. Files and
drift fingerprints are unchanged. Use `explore profile|map --use-project` for the
structured population, screened by the declaration withholding policy. A
description with no `dex.population` metadata is never edited, even when it says
`Population:`. The hosted dbt Cloud catalog is not covered.

A Databricks Metric View has no metadata key to hold `dex.population`, so its
catalog keeps a view `comment` up to the first `Population: ` it holds and
withholds the rest, with a note, whatever wrote it. A derived or annotated view
carries its population only there. A Snowflake Semantic View has no metadata key
either, so its catalog does the same with a logical table's `description` (#1292):
a derived or annotated table carries its population only as that description's
last sentence.
