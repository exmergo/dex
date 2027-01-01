# The dex-core command contract

This is the integration keystone. It is the boundary between the agent
and the engine, and it is what keeps every agent surface thin: each surface calls
the same subcommands and reads the same envelope, so no surface re-implements
logic.

## Shape of the boundary

- A surface (SKILL.md or AGENTS.md) tells the agent which subcommand to run.
- A thin PEP 723 wrapper (`skills/<skill>/scripts/run.py`) runs it via
  `uv run --no-project` against the pinned engine version, installing the connector
  extra it resolves at runtime (an explicit `--connector`, then the `connector:` in the `.dex/config.yml`
  found by walking up from the run directory to the git root, then DuckDB), so the
  pin stays connector-neutral. `uv` is therefore a prerequisite, and the wrapper
  holds the envelope contract even there: with no `uv` on `PATH` it refuses with a
  `reason: prerequisite` error envelope naming the install command, rather than
  failing the exec. It is the one refusal built by hand, because the engine that
  would otherwise build it is what is missing. Two commands need more than a
  warehouse client, and both are resolved the same way, from the command being run
  rather than installed always: `explore cluster` adds `[cluster]`, and
  `explore semantic` adds `[semantic-api]` plus, where a statement might be
  rendered locally (any mode but `list`, without `--api`), `[semantic]`, and
  `[slayer]` where `semantic.vendor` is `slayer`, in place of `[semantic]`, since
  SLayer renders its own `query` and `values`. `[cube]` follows the same
  `semantic.vendor` read for the same commands where the vendor is `cube`, is
  always taken by `semantic cube`, and a
  Cube `query` or `values` never takes `[semantic]` either. `[metric-views]`
  follows the same read where the vendor is `databricks`, is always taken by
  `semantic databricks`, and never takes `[semantic]`. `[semantic-views]`
  follows the same read where the vendor is `snowflake` (also a connector name,
  whose extra still comes from `connector:` alone), is always taken by
  `semantic snowflake`, and never takes `[semantic]`.
  A repo that runs neither resolves neither scikit-learn nor MetricFlow.
- That environment is uv's own, and `--no-project` is what keeps it so. Without it
  uv discovers whatever Python project the caller is standing in, builds it, leaves
  a `.venv/` and a `uv.lock` in their repo, and puts their dependencies on the
  engine's import path: unreviewed writes into a tree dex was asked only to read,
  and an engine no longer running against the closure it pinned. The invariant is
  asserted structurally on the commands the wrapper builds, in the safety spine.
- `--warm` is the wrapper's own flag and the only one it answers itself, stripped
  before the argv reaches the engine. It resolves extras through the same path a
  real run does, installs them, prints one envelope naming what it installed, and
  exits without running a command. That is what lets a container build, a CI setup
  step, or a first-time install pay a cold resolution once instead of leaving it on
  an interactive caller's clock, and resolving through the shared path is what
  keeps it from warming an environment the next command would contradict.
- The engine prints **exactly one** sanitized JSON envelope to stdout and nothing
  else. Diagnostics go to stderr. That includes an argv the parser refuses (a
  missing argument, an unknown flag or command, a bad value): a `reason: request`
  error envelope carrying the parser's message, exit 1, with the usage on stderr.
  Only `--help` and a bare `dex` print their own text, and exit 0.
- Every envelope carries a constant `connection` block. On success it names the
  resolved connector, its non-secret target coordinates, and the source of that
  resolution (`flag`, `.dex/config.yml`, `environment variable`,
  `dbt profiles.yml`, or `directory-local inference`). Commands that resolve no
  warehouse keep the same shape with null/empty fields. This includes the
  wrapper's missing-uv refusal and warm-up responses: their connection fields are
  null/empty and all cost fields are null, because no warehouse was contacted or
  query priced. The block is assembled from facts already resolved by the command
  and never opens a connection or spends merely to describe one.
- `DBT_PROFILES_DIR` locates `profiles.yml` for dbt operations and the
  last-resort credential fallback. It does **not** select dex's connector or
  override `--connector`/`--path` or `.dex/config.yml`; help and no-connector
  refusals say so explicitly.
- The agent reads the envelope and decides the next step.

State persists in the dbt project (the source of truth) and the `.dex/` cache, so
subcommands are **stateless**: the agent orchestrates multi-step flows by
re-reading them between calls. Credentials never cross this boundary, and nothing
reaches agent context except through the sanitized envelope: values cross only
from profiled, PII-cleared columns, bounded and capped by the query firewall.
Every `errors` and `warnings` entry is redacted as the envelope is printed
(`key=value` and `key: value` secrets, `Bearer` and `Authorization:` credentials,
query-string secrets, and URL passwords), since a message often quotes text dex
did not write.

## The command surface

Capabilities, not final spelling. Implemented incrementally: `demo`, `procedure`, `feedback`, `connect test`,
the `config` group, the `explore` group, the authoring surface (`transform`,
`semantic`), and the `maintain` group are live.

```
dex demo [path]                   -> generate a seeded local DuckDB warehouse (the
                                     shop's 7 tables and 29,512 rows, a loader's shipments
                                     holding 168, and Elementary's 4 holding 48) plus a
                                     .dex/config.yml beside it, so a
                                     first run needs no warehouse and no credentials,
                                     and a small dbt project under demo_project/dbt/ with the
                                     seeded history of seven weekly builds (Elementary's
                                     tables in main_elementary, dated back from when
                                     the demo ran, and the newest build's artifacts)
                                     in which one test starts failing for a key loaded
                                     twice and, in the newest build, a freshness test
                                     fails for shipments that landed after it started,
                                     so maintain incidents and maintain diagnose have
                                     two incidents to read (#1477, #1623), and a dbt
                                     semantic layer, one
                                     semantic model keyed on the failing column, so
                                     diagnose names what reads it (#1478), and one mart
                                     with a 07:00 Europe/Rome deadline; beside it,
                                     demo_project/orchestration/, a Dagster project
                                     running that dbt project with the schedule
                                     transform plan derives, which dg dev loads and
                                     runs offline, and demo_project/dagster_home/
                                     (#1741), written where Dagster is missing too;
                                     reports every artifact under data.created and
                                     names what to run next under data.next_steps,
                                     dg dev and the two settings the demo leaves
                                     to the user (orchestration.instance.url,
                                     orchestration.vendor) included. A relative path
                                     resolves against --repo-root and is reported
                                     relative to it; the next steps carry the same
                                     --repo-root so they run as printed. Create-only
                                     and not confirmable: an existing target refuses, no
                                     directory is ever created, and an existing config
                                     at or above the target is left alone with a warning
dex procedure [--block] [--check <file>... [--against-latest]]
                                  -> the agent procedure every skill and AGENTS.md
                                     carry, held once in the engine: data.text,
                                     data.digest, data.engine_version, data.markers.
                                     --block adds data.block, the text between the
                                     dex:procedure markers, to paste into CLAUDE.md or
                                     AGENTS.md (procedure itself writes neither). --check reads
                                     each file and reports its copy current, stale,
                                     missing, malformed, absent or unreadable under
                                     data.copies, never echoing content; any copy that
                                     is not current is status error (reason request).
                                     --against-latest also reads the latest release's
                                     version (PyPI) and procedure (GitHub), and adds
                                     data.latest (version and digest, never the text;
                                     absent when no copy is current, since nothing is
                                     looked up then): a copy that matches this engine but
                                     not that release is behind (both versions, both
                                     digests, upgrade), and one the lookup could not
                                     settle is unchecked with a reason_code; both are
                                     warnings and neither fails the check. The only
                                     form that sends a request.
                                     Routed before any engine: no config, no connector
                                     extra, no connection; allowed in values-free mode
dex feedback [--command <sub>]    -> what a bug report needs: data.environment (versions,
                                     OS, connector and semantic vendor names, result
                                     mode; never a target, credential, path or value),
                                     data.links (bug and feature issue forms prefilled
                                     from it) and data.guidance. Nothing is sent. Routed
                                     before any engine; allowed in values-free mode. A
                                     reason: internal error envelope carries data.report,
                                     the same prefilled bug link, never the error text
dex connect test                  -> {capabilities, dialect, read_only: true,
                                     lock_scope: how far the store's spend lock
                                     reaches, so how far the cumulative ceiling binds}
dex config get [key]              -> the effective value of every setting, or of those
                                     under key, as flat rows under data.settings: value,
                                     source (file, default, derived, or environment), the
                                     line it was written on, and as_written when the
                                     file's spelling was normalized. A value under a
                                     credential-like name is withheld, except a setting
                                     that names an environment variable
                                     (orchestration.instance.token_env), whose value
                                     the schema holds to a name. Reads only the
                                     file, before any engine exists: no connection, no
                                     connector extra. Refuses a file no command could
                                     load, naming its problems in data.problems
dex config validate               -> every problem in .dex/config.yml by setting and line,
                                     running nothing else: syntax, values the schema
                                     refuses, keys dex does not read (with the key each
                                     was probably meant to be), keys written twice,
                                     credential-like keys. problems[].fatal marks the ones
                                     that stop every other command. Any problem is status
                                     error, reason configuration, so it gates CI alone
dex config set <key> <value>      -> an in-place edit that keeps every comment, the key
  [<key> <value>...]                 order and every other line: needs_confirmation with
                                     the diff and nothing written, then the same command
                                     with --confirm writes it. <value> is YAML read the
                                     way the field reads it. Several pairs make one
                                     change, for keys only valid together. Refuses a
                                     change that adds a problem stopping commands; one
                                     already in the file is a warning, so a broken file
                                     is repaired one key at a time. Refuses a
                                     credential-like name in the key or inside the
                                     value. A config that is a symbolic link is refused
                                     (reason configuration), by unset too: the link and
                                     its target stay as they are. data.changes is one row per value (key,
                                     before, after, or withheld). --comment "<text>"
                                     (one pair only) writes # lines saying why the
                                     value is there: above the first item a list gains
                                     (a one-line flow list becomes a block list), else
                                     above the key; a list the value extends keeps
                                     every line it had, its comments included. A
                                     comment reading as a credential is refused (#1473)
dex config unset <key> [<key>...] -> removes settings with the same in-place edit and
                                     handshake as set. Takes a key dex does not read and
                                     a whole block; a block left empty goes too, with
                                     one blank-line separator. A key the file does not
                                     write is ok, changed false, with a note naming the
                                     nearest key it does. A key inside one list item is
                                     refused: the list changes whole, through set.
                                     Refuses a removal that adds a problem stopping
                                     commands
dex explore inventory [--rank]    -> ranked object summary (counts, sizes; no rows). --rank caps at 30
  [--limit N] [--all]                objects by default (kept by rank); --limit widens it, --all lifts
                                     it; both no-ops without --rank
  [--include-elementary]             a ranked call leaves the Elementary dbt package's own tables out
                                     (#1311), named in data.excluded with a note; this ranks them
                                     with the rest. An unranked call lists every object.
                                     A table that is a raw log by its column names carries raw_log
                                     (#2114); a billed connector offers its ledger's read under
                                     data.offer, and the inventory itself stays free
dex explore profile <objects>     -> column profiles + PII flags + candidate keys, grain, data-quality warnings.
  [--columns all]                    Verdict fields (grain, keys, data quality, row count) lead the
                                     payload, columns trails; by default columns is summarized to the
                                     ones carrying a finding, with the rest in elided_column_count.
                                     --columns all restores every column. A per-column field that is
                                     null on every column shown is dropped from each and named once
                                     in suppressed_fields (always present; empty means nothing was
                                     dropped). Each value_domain carries its most frequent
                                     profile_value_domain_cap values (.dex/config.yml, default 25)
                                     with the rest counted in its elided. Both reduce the payload
                                     only, never the cached profile
  [--target dev]                     also reads the dev namespace for this one command (#893), as
                                     maintain verify --target dev does: a model whose only build is
                                     the dev one becomes profileable without widening the committed
                                     allowlist. --scope still only narrows, nothing is written back,
                                     the cost guard prices the scan; prod-looking targets refused.
                                     Also reads the namespaces dbt derives from the dev one for the
                                     project's models (a package's +schema, #1155), named in notes.
                                     DuckDB: its dev target is the file already read, so the flag
                                     widens nothing and a note says so
dex explore relationships         -> inferred + declared joins with confidences + inference notes
                                     (declared covers both a relationships test and a join the
                                     semantic layer declares; `semantic_join_count` splits them)
  [--include-elementary]             the Elementary dbt package's own tables are left out of
                                     profiling and inference (#1494): not priced, no join among
                                     them inferred, named in data.excluded with a note; this
                                     profiles them with the rest
dex explore map [--detail]        -> write/update the .dex cache, and return the map:
                                     per top-ranked object its grain, key, notable
                                     columns, PII flags and data-quality findings,
                                     plus the join edges, alongside the counts. Every
                                     cap binds in every mode and every elision is
                                     counted in notes; --detail widens the selection,
                                     never the caps. No column value ever appears
  [--include-elementary]             the Elementary dbt package's own tables are left out
                                     of ranking and profiling (#1311), named in
                                     data.excluded with a note; this ranks them
dex explore diagram               -> the cached map as a Mermaid erDiagram, in `data.mermaid`;
                                     free and connectionless (a store read, no warehouse);
                                     declared joins solid (a relationships test or a shared
                                     semantic-layer entity, the latter naming the entity in
                                     its label), inferred dotted, and a cardinality
                                     drawn only where the cache proved it; draws profiled,
                                     joined objects with their grain/key/join/PII columns
                                     (--full for every eligible object and column); every
                                     elision is counted in notes; dex writes no file
  [--include-elementary]             the Elementary dbt package's own tables are left out
                                     (#1494), recognised over the cache's identifiers, so the
                                     command stays free; named in data.excluded with a note;
                                     this draws them
dex explore lineage               -> the project graph from the dbt manifest on disk: sources,
  [--select <selector>...]           models, seeds, snapshots, semantic models and metrics,
  [--upstream [N]]                   with typed edges (ref, source, semantic_model,
  [--downstream [N]]                 metric_input), each node's declared grain, population
  [--for-plan <id> |                 shape, PII flags and attached tests, plus semantic
                                     model entities, dimensions and measures by name and
                                     type or aggregation code; identifiers, codes
   --for-plan-file <f>]              and counts only, versioned (schema dex.explore.lineage,
  [--compare <selector> <selector>   schema_version 2) against a shipped JSON schema; free
   [--feeds]] [--full]               and connectionless (no parse, no warehouse); --select
                                     is dbt syntax evaluated in-process, and a method only
                                     dbt evaluates is refused by name; --for-plan marks each
                                     node edited, reached or outside, with comparison and
                                     build evidence per node, unchecked with a reason code
                                     where nothing checked it; budgeted (200 nodes, 400
                                     edges), every cut counted; --full lifts the caps.
                                     --compare marks each node both, first or second, by
                                     which of two selectors reads it (--feeds: feeds it),
                                     with uncapped counts in data.comparison
  [--columns]                        adds to each ref and source edge the parent's columns
                                     the child reads, from dbt's compiled SQL: columns
                                     ({from, to}, what feeds a value), row_columns (what
                                     decides its rows) and other_columns (named, no use
                                     found); data.indeterminate lists what was not traced
                                     with a reason_code and data.completeness says whether
                                     that is empty; never an edge the manifest lacks
  [--column <model>.<column>]        one column's path: up to its sources, or with
                                     --downstream down to what reads it
  [--json-paths]                     with --column on a JSON column: data.json_paths lists each
                                     path of it that is read, with every model and column that
                                     reads it, and whether that is all of them (completeness);
                                     on every edge a pair read by path carries json_path
                                     data.warning_codes lists lineage warnings in order
                                     (code, leaves_out and count when stated). Shared CLI
                                     notices may precede them in warnings
dex explore query "<SELECT ...>"  -> firewall-approved SELECTs, capped and row-major
  [more...] | --sql-file <path>      (variadic: one call answers several questions; a file takes
  [--across <ds,ds>]                 one statement per line or semicolon-separated statements;
  [--target dev]                     --across runs each statement once per mirrored dataset,
                                     named as {ds} in the SQL, under one handshake).
                                     --target dev (#1133) reads what transform build wrote, for this
                                     one command, exactly as explore profile --target dev does (the
                                     dev namespace and the ones dbt derives from it); firewall, PII
                                     gate, values-free mode and cost handshake unchanged; prod-looking
                                     targets refused. Without it, a relation in the dev namespace
                                     outside the source scope is refused naming the namespace and the
                                     flag. A refusal for an uncached relation behind a connection that
                                     cannot open (a locked DuckDB file) says why
dex explore shape <relation>      -> the structure of one text or JSON column that holds JSON: every path, its
  --column <column>                  types and the rows that hold it, never a value; an object used as a map is
  [--depth N] [--max-paths N]        one path with its distinct keys counted and withheld; validates against a
  [--map-keys N] [--target dev]      shipped JSON schema (schema_version 1)
dex explore cluster <object>      -> k-means over a bounded sample of numeric non-PII non-key columns
                                     (a key is a unique column, a column that joins out, or one named like one);
                                     returns cluster sizes + centroids (means) + silhouette, no rows
                                     (--features to choose columns, -k to fix the cluster count)
dex explore semantic list         -> the semantic layer as the object graph it is, in one shape from either
  [--metric <m>]                     backend: semantic models, metrics (composition, the measures behind the
  [--for-dimension <d>]              number, the grains it can be queried at, and the time column a time
  [--search <t>] [--full]            grouping resolves to), dimensions, entities with one declaration per
  [--local|--api]                    semantic model, and measures. Each semantic model carries the physical
                                     relation it sits on and each element the column behind it, which is what
                                     connects a metric to the objects `explore map` describes; the hosted API
                                     exposes no relation and declares that gap. Costs no warehouse query on
                                     either backend.
                                     Three ways to narrow it, all free and all composable, and all named in
                                     the payload so a subset is never mistaken for the layer. --metric keeps
                                     those metrics and what they reach; --for-dimension is the reverse lookup,
                                     the metrics groupable by all the named tokens, which is also the cheapest
                                     way to find the metrics that share an axis; --search matches a word
                                     against every element's name and the project's own words about it, and
                                     resolves to the metrics it touches, or in a layer with no metrics to the
                                     elements that match. A search term that matches nothing is
                                     named in a note rather than refusing, unlike an unknown metric name.
                                     --undocumented then keeps the elements with no label or no
                                     description, and `documentation` counts both per kind. A field the
                                     backend cannot supply, or a label it fills in itself, is named
                                     under `unavailable` there and has no count.
                                     Budgeted like `explore map`: 50 semantic models, 60 metrics, 150
                                     dimension rows, 50 entities, 60 measures, 40 groupable tokens per metric.
                                     Every cut is counted in `elided` and named in `notes`, `elided` is present
                                     with its zeros so a complete catalog says so, and --full lifts the caps.
                                     The defaults leave an ordinary layer uncut, so a cap only bites one that
                                     was already too large to read in one payload
dex explore semantic values <d>   -> one dimension's value domain: what a filter on it may be filtered to,
  [--metric <m>] [--local|--api]     capped and columnar like `explore query`. A PII-flagged dimension refuses
                                     the command rather than being screened, because the whole output is
                                     values. `scoped_to` says whether these are the column's own values or the
                                     ones present for a metric, which is the only way a dimension behind a
                                     join can be read at all
dex explore semantic query <m,m>  -> one governed metric query, capped and row-major like `explore query`.
  [--group-by <d>] [--where <f>]     --local renders the SQL with MetricFlow and executes it through dex's own
  [--order-by <c>] [--grain <g>]     connector, PII gate, read-only assertion, relation pre-check and cost
  [--limit N] [--local|--api]        handshake; --api sends it to a hosted dbt Cloud deployment, which executes
                                     server-side where dex's cost guard is structurally unavailable and every
                                     result says so. A local list, values or query read from a compiled
                                     semantic manifest older than a semantic YAML file warns with the file and
                                     `dbt parse`, and so does its refusal of an unknown metric or dimension or
                                     a query that fails to resolve. The check sees only newer files that parse
                                     and still declare semantic_models or metrics, so no warning does not prove
                                     the manifest current
dex init [<name>]                -> complete project setup: new dbt-backed Dex project,
                                     complete DuckDB demo, existing dbt adoption, or
                                     exploration without dbt. .dex/ stays at repo root;
                                     a name creates dbt beneath it, '.' is in-place.
                                     TTY questions/completion go to stderr; stdout is
                                     one JSON envelope. Noninteractive missing inputs
                                     are structured, never prompts. Existing config
                                     changes return a diff requiring --confirm.
                                     README/agent managed sections preserve authored
                                     content. Verifies connection; never scans tables,
                                     runs builds, or chooses budgets during setup.
                                     data.readiness separates configuration, connection,
                                     build_prerequisites, and build (unchecked).
                                     data.elementary reports the Elementary package on
                                     the selected project (declared, declared_in,
                                     declared_version, source, installed, release, read
                                     from the repository with no dbt parse) and `install`:
                                     `written` (a project init creates declares it in
                                     packages.yml and configures it in dbt_project.yml,
                                     in its own diff), `planned` (a project init adopts
                                     gets the same two edits as a stored transform plan,
                                     plan_id and plan_diffs, never written by init; a
                                     rerun reports the same unapplied plan), `present`
                                     (already declared: its release, nothing offered),
                                     `declined` (--no-elementary, or "no" to the TTY
                                     question) or `not_offered` (a file written in a form
                                     an in-place edit would reformat, with the reason).
                                     The install pins elementary-data/elementary 0.26.1,
                                     sets models.elementary +schema: elementary and
                                     +enabled: "{{ target.name != '<dev target>' }}" (so
                                     a dev build runs none of its models or hooks) and
                                     vars.test_sample_row_count: 0. next_steps add
                                     `dex transform deps` and, as the user's to run,
                                     `dbt deps` and `dbt run --select elementary --target
                                     <dbt_prod_target>` on production (#1464).
                                     Where the package is present or offered,
                                     data.elementary.allowlist says whether the committed
                                     source allowlist reaches the schema it writes in
                                     production (#1473): `not_applicable` (no allowlist,
                                     DuckDB), `reached` (`unrestricted` when empty),
                                     `proposed` (namespace, source `prod` or `profile`,
                                     and the `dex config set ... --comment` that adds
                                     it, never written by init; checked first by
                                     opening a connection with that entry alone, and
                                     `exists: null` where that could not be asked),
                                     `not_created` or `unreadable` (the connection
                                     cannot open it yet, so no command is proposed: an
                                     entry naming a schema that does not exist makes
                                     every command refuse the allowlist; rerun init
                                     after the package's first production run), or
                                     `unresolved`
                                     (reason_code `prod_unset`, `prod_target_unset`,
                                     `custom_schema_naming`, `templated_config`,
                                     `nested_schema_config`, with the command that
                                     settles it or a template to fill in). The schema is
                                     dbt's naming of the package's +schema for
                                     production (<prod>_<custom>, or <custom>_<prod
                                     target> under the layered override), production
                                     read from <connector>.prod else the profile output
                                     dbt_prod_target names, never the dev namespace.
                                     `proposed` and `unresolved` add a missing input
                                     (source_allowlist, elementary_schema) with
                                     blocking: false: a non-blocking input leaves init
                                     ok, and only blocking inputs make it an error.
                                     data.prod_target proposes dbt_prod_target from the
                                     profile's output names alone, never an output's
                                     fields (#1658): an output beside the dev target
                                     whose name transform build refuses as production
                                     (prod, production, prd, live, release, main, any
                                     case). One is `proposed` (target and the `dex config
                                     set dbt_prod_target ... --comment` that sets it,
                                     never written by init); several are `unresolved`
                                     (reason_code `several_candidates`, each listed
                                     under candidates, none chosen). Either adds the
                                     missing input dbt_prod_target with blocking: false.
                                     null where dbt_prod_target is already set or no
                                     output looks like production.
dex transform init "<name>"       -> legacy bootstrap of a dbt project skeleton; requires an explicit
                                     --connector (never defaults); refuses if a project exists;
                                     --layered-schemas routes staging/intermediate/marts to their
                                     own <layer>_<target name> schemas; warns when a target
                                     namespace already holds objects (free metadata check);
                                     --orchestrator dagster also writes a Dagster project under
                                     orchestration.path, and alone writes it around the existing
                                     dbt project (data.orchestration: files created and found, the
                                     package, the target, and the dex config set it proposes)
dex transform plan "<intent>"     -> proposed dbt edits as diffs (nothing applied yet); a plan that
                                     rewrites an existing model carries data.refactor_comparison_offer:
                                     per model the transform compare command and static_attribution
                                     (unattributed, unmeasured, none, attributed), and data.next names
                                     the comparison before apply; baseline_ready false with
                                     per_model[].blocked_inputs says the baseline does not build yet
                                     and leads with the repair in a plan of its own, and
                                     mixed_with_repair (with a warning) names a plan carrying that
                                     repair beside the rewrite, which cannot be compared (#1114); data.identifier_conversions names
                                     each cast/try_cast/lower/upper/trim the plan adds to an identifier
                                     and, gated like row attribution, counts what it does to entities
                                     (failed, merged, respelled, matched, prior identities lost), with
                                     a status of lossless, declared, undeclared or unchecked (#861),
                                     matching only partner keys its filters keep and carrying a later
                                     CTE's row filters back, naming the rest (#1073);
                                     data.change_scope (#1115), static and free: per existing
                                     model the plan rewrites, population changed / kept /
                                     unchecked and each output removed, added, retyped,
                                     re-aggregated or re-NULLed (an aggregate is followed
                                     through the CTEs its column reads, so one moved into a
                                     CTE whose rows are produced alike is not
                                     re-aggregated, #1253), every judged change declared
                                     (an assumption names its column) or undeclared (a warning),
                                     carried to a --for-plan build's
                                     completion.obligations.change_scope; a changed driving relation
                                     or a declared population.parent removed or replaced is kind
                                     redriven (reason redriven, against applied or earlier_plan),
                                     declared only by an assumption at request or contract tier (#1228);
                                     data.change_scope.removed_tests (#1420) lists each unit test,
                                     data test (on a model or its versions, a snapshot, a seed or a
                                     source table) and deleted singular test file the plan removes
                                     (kind, name, model / models / snapshot / seed / source, version,
                                     column, path) with a warning, even on a plan that rewrites no
                                     model, and never refuses; an edited test, a moved one and one
                                     carried to a model whose file the plan renames are not removed;
                                     data.model_versions reports each native dbt versioned model
                                     the plan touches: versions (label, file, file_source,
                                     relation), the default before and after, each consumer's ref
                                     and what it resolves to before and after, relation_changes,
                                     contract_changes, and manifest (confirmed / contradicted /
                                     unchecked, from dbt's parse of the post-change project). A
                                     version no file builds, two versions on one file or a plain
                                     entry beside a version is refused by code; a promotion is a
                                     warning naming each consumer it moves; independent_models
                                     names a <model>_v<N> copy that is not a version (#859;
                                     skills/transform/references/model-versions.md). A `toggle`
                                     key in the payload (only this command takes one; #1113) states
                                     a flag that stays live: variable, on_value and off_value (both
                                     required), the governed columns and exempt_models. data.toggle
                                     compiles every project model at each value and names each one
                                     still outputting a governed column off, or losing one on, from
                                     compiled SQL alone, so a select list or group-by count gated
                                     in Jinja is judged at both values; a model that does not compile
                                     is set aside on its own record, a flag read in a macro is
                                     attributed to the models calling it (macro_reads), and a disabled
                                     model that reads the flag is named under not_compiled (#1156;
                                     skills/transform/references/feature-toggles.md).
                                     A declaration stating partitions writes the window into the
                                     model's one {% if is_incremental() %} branch as a nested
                                     {% if var('min_date', none) is not none and var('max_date',
                                     none) is not none %}, its {% else %} the branch verbatim; any
                                     rewrite in the plan (Dex's or the payload's) is refused, naming
                                     the model, where the fallback is not the original branch
                                     verbatim, the full build changed, or the window arm is not
                                     >= min_date and < max_date on the partitions' column, and none
                                     is offered a compare; an edit to a model already carrying the
                                     window is held to the same checks (#1905). partitions is refused, naming why, where no window can
                                     be written (no one flat branch, no single watermark comparison),
                                     and where a re-run would load the window twice (append, or merge
                                     or delete+insert with no unique_key); a model reading both vars
                                     is accepted as written, under the same replay rule, and refused
                                     where it reads them only outside its is_incremental() branch
                                     (#1739, #1904; skills/transform/references/declarations.md)
dex transform apply [plan-id]     -> write diffs into the dbt project (a reviewable git diff);
                                     no id means the latest unapplied plan of any kind, named in
                                     data.resolved_plan and a warnings line, and an empty id is refused
                                     (reason: request) rather than read as no id (#1103); once
                                     something is written, data.commit_trailer is the
                                     Co-authored-by line the commit of those files ends with;
                                     data.refactor_comparison reports each rewritten model's recorded
                                     comparison verdict or not_compared, never enforced
                                     A stored plan with an undeclared population change is refused
                                     (reason: request, data.undeclared_population_changes) until an
                                     assumption records it or --accept-population-change "<reason>"
                                     accepts it, recorded on the plan (#1230)
dex transform plans               -> list stored plans, pending and applied, newest first
dex transform references <name>   -> where each name is used: model SQL, schema.yml, dbt_project.yml,
  [more...] [--kind K] [--full]      macros, semantic YAML, seed headers, installed packages. Repo-only
                                     and free on every connector; it opens no connection and needs no
                                     extra, so it is routed ahead of the dialect gate the rest of the
                                     authoring surface passes. Jinja-aware, so a var() read inside a
                                     macro counts; a reference it cannot resolve statically is reported
                                     under data.indeterminate rather than dropped. data.completeness is
                                     `complete` only once every reason to doubt it is ruled out, and
                                     data.limits names the rest. Capped, with every elision in notes;
                                     --full lifts the caps. --usage adds, for each model.column, how
                                     other models filter, branch on or aggregate it, grouped and
                                     counted (a bare column name is refused). --kind takes
                                     semantic_model too: the index holds sources, seeds, snapshots,
                                     semantic models and metrics as nodes with their kinds, and each
                                     source(), semantic model model: and metric input as an edge (#1711)
dex transform graph-check         -> the reference index compared with the graph that runs (#1714): the
  [--graph-file <f>] [--full]        manifest on disk (depends_on), or a dex.project_graph file an
                                     orchestrator wrote. Each edge on one side only under
                                     data.disagreements (only_in_index / only_in_graph, with a reason
                                     where known), each built node one side lacks under data.nodes,
                                     and each endpoint naming no node under data.unresolved
                                     (bare_name, unknown_version, not_a_node, unread_version_pin,
                                     indeterminate_ref, source_id_form, undeclared_input,
                                     unread_metric_type). data.status is agree only when all three are
                                     empty. Against the manifest, semantic models (semantic_model:<n>)
                                     and metrics (metric:<n>) are nodes and their edges are compared
                                     (#1711); a graph file holds none, so against one those edges count
                                     as out of scope. Against a graph file, ephemeral models it
                                     does not list are contracted (data.contracted). Identifiers, codes
                                     and counts only; capped at 100 per list, --full lifts. No manifest
                                     is a refusal naming dbt parse. Repo-only and free on every
                                     connector: no connection, no dbt
dex transform rename <kind>       -> every edit the rename needs, as one plan: the definition, every
  <old> <new> [--edits-file <f>]     model that selects it, every schema.yml that documents or tests it,
                                     every semantic reference, and a seed header. <kind> is one of
                                     column, var, model, seed, snapshot, macro, source. A column must
                                     be named `model.column`: a bare name is refused, because a report
                                     may answer imprecisely and a rewrite may not. Scoped to the
                                     defining node and its ref() descendants. Repo-only and free.
                                     REFUSES rather than partially applying: on a reference dex could
                                     not resolve statically, on a name an installed package also
                                     defines (renaming this project's copy un-shadows the package's),
                                     on a column handed to a macro as a literal string, and on a model
                                     whose SELECT list it cannot read. A bare `select *` is not a
                                     refusal: it provably carries the column through, needs no edit,
                                     and the plan says so. --edits-file carries related hand-authored
                                     edits into the same atomic plan
dex transform remove <kind> <name>   -> the definition removed, and every read verified gone. Same kinds
  [--edits-file <f>]                 as rename, same refusals. On var, a `retirement` key in the payload
                                     states which behavior survives (retained_value, required) and what
                                     each output holds; data.retirement holds the proposal to it from
                                     compiled SQL, transform compare compiles its baseline at that value,
                                     and build --verify --for-plan checks the built columns
                                     (skills/transform/references/feature-retirement.md).
                                     A `*` over an untouched model, seed or profiled source is read
                                     with the toggle check's catalog (#1170). Column-parse limits
                                     alone run the full contract, with data.retirement.column_reads
                                     naming any file removed_column_still_read could not read
                                     (#1172). Where the scan cannot finish otherwise (unread YAML or
                                     a package, a dynamic var read), `scope: authored`
                                     keeps those checks for the outputs the contract names and
                                     reports discovery unchecked (data.retirement.discovery, and a
                                     reference_discovery record in the build's verification).
                                     dex authors the removal of the
                                     definition and REFUSES while any read survives, naming each with
                                     a file and a line. For a scaffolded model ending in a
                                     trailing `select * from <cte>`, a removed column's definition
                                     is deleted from that CTE's projection (including its comma).
                                     Other reads, such as filters or downstream projections, still
                                     refuse: dex never guesses what those expressions should become.
                                     Pass hand-authored read edits with --edits-file and they are
                                     validated and stored in this same plan
dex transform place <column>      -> where a derived column shared by several models belongs: the
  --targets <m,m> --expr "<sql>"     lowest model in the ref() graph that every target descends from
  [--explain]                        and that already projects the inputs the expression reads. The
                                     inputs are parsed out of --expr, so they cannot disagree with it.
                                     Defines the column there and threads it down every chain, with a
                                     schema.yml entry at the ancestor and at each target and none in
                                     between. data.reasoning names the ancestor, why it is the lowest,
                                     which targets descend from it, and the chain, because a proposal
                                     has to be arguable. Where there is no common ancestor, where the
                                     lowest one lacks an input, or where two tie, data.strategy is
                                     `per_target` and the reason is stated rather than the worse thing
                                     being done quietly. --explain returns the reasoning and stores no
                                     plan. Repo-only and free
dex transform repair <node>...    -> the project override that repairs each package model whose
                                     latest build attempt failed, drafted as one stored, unapplied
                                     plan (#1229; every failed model in one call, since each disables
                                     its node in the same dbt_project.yml): the package's SQL restated as
                                     <model path>/overrides/<node>.sql (package macros qualified,
                                     each var() given what the package node saw, a relation var
                                     inlined so a project var cannot cycle, materialized/schema/alias
                                     restated) and +enabled: false for the node in dbt_project.yml,
                                     written in place. Inside the calls the error names, and only
                                     there, each column of the offending type is converted where the
                                     input's cached profile settles it (all NULL: a cast through text;
                                     epoch seconds/ms: the epoch reader, meaning_changing: true; ISO
                                     text: a parse), else left as written, unresolved with a
                                     reason_code. Compiled, then bound on dev reading no row (DuckDB
                                     limit 0, BigQuery dry run), each further type error converted
                                     the same way. data.repair leads the payload (status, plan_id,
                                     compiled, next, nodes[]). A --for-plan build of it carries
                                     data.completion.obligations.repair, one `repair: satisfied` entry
                                     per override whose every check held
dex transform declare [<model>]   -> declarations for models that already exist, opt-in. One stored
  [--edits-file <f>] [--limit N]     plan proposing, per selected model, only the measured facts its
  [--intent "<text>"]                YAML does not state: the grain, a key or foreign_key role, a
                                     references to a model/seed/snapshot of this project or an
                                     installed package (#1155), and
                                     semi_additive for a running total, each under data.proposed with
                                     its evidence. Selector as `maintain verify` (names, repeatable,
                                     comma-separated; none = every model), read from the repo alone;
                                     a version is selected and proposed by its label, dim_teams.v2,
                                     and the bare name selects every version (#895).
                                     A declared field is never proposed, so a second run after apply
                                     is a no-op. Unit shape, NULL facts, PII and value domains stay
                                     evidence in data.declarations.<model>.drafted; intent stays in
                                     missing unless the payload's declarations supply it (they win
                                     field by field; edits are refused). Every model not proposed is
                                     in data.skipped with a reason (not_a_model, python_model,
                                     sql_unreadable, unprofiled_inputs + a profile
                                     command that can reach the input, --target dev for a
                                     dev-only build outside the allowlist, none with the reason
                                     for a name matching several profiled relations, nothing_drafted, complete, not_writable,
                                     package_documented for an override of a model its package
                                     documents). Capped at 25
                                     proposals (--limit only narrows); skipped models do not count,
                                     the rest are data.elided_count and a note. Nothing to propose
                                     stores no plan (plan_id null). Rendered, parse-gated and stored as
                                     a transform plan declaration. Repo-and-cache only and free
dex transform build --target dev  -> cost preflight FIRST; runs only with --confirm and a budget;
             [--verify]              auto-runs dbt deps when packages are declared but not installed.
             [--for-plan <id>]       --verify sweeps the nodes this build ran for correctness and
             [--for-plan-file <f>]   reports the findings in the same envelope, under
             [--no-install-deps]     data.verification; findings never change the status
             [--select <s ...>]      --full-refresh passes dbt's flag, for after an incremental
             [--full-refresh]        model's logic changed: priced as the full rebuild, the
                                     rebuilt nodes named under data.full_refresh, recorded in
                                     data.evidence.invocation.full_refresh. Every dbt invocation
                                     writes data.artifact_directory, a path relative to the
                                     dbt project directory (data.artifact_directory_relative_to
                                     is dbt_project), or only the final directory name when the
                                     target path is outside the project
                                     (data.artifact_directory_relative_to is directory_name),
                                     which transform.artifacts
                                     sets: isolated (default) <target-path>/dex/<dbt-version>,
                                     or shared, refused when another runtime left it incompatible
                                     data.outcome says what the run established, which success cannot:
                                     success is dbt's exit code and an empty selection exits zero, so
                                     empty_selection, unrelated, partial, skipped, indeterminate,
                                     stale, failed and not_run are all distinguishable from
                                     validated. A node status outside dbt's known words is
                                     indeterminate: never built, never validated, not a failure.
                                     built_unverified replaces validated where a named plan left
                                     part of the change open (data.completion.unverified, #1230);
                                     data.evidence.outcome keeps validated. With --verify and a plan,
                                     findings carry attribution (introduced, unattributed, existing),
                                     introduced first, judged against the last --verify build before
                                     the plan was applied (data.verification.introduced, .attribution).
                                     With --verify and a plan, the models the plan rewrote and every
                                     unedited model below them are re-executed against the tree before
                                     the plan (rows, keys kept/removed/added, a mart's changed columns;
                                     counts only) under data.verification.impact and
                                     data.completion.impact, largest change first (#1231); an unedited
                                     model whose rows or keys moved is downstream_population_changed
                                     data.evidence carries the invocation, typed per-node statuses,
                                     the selection asked for against what it got, the manifest and
                                     run-results digests, the relations this run's successful nodes
                                     generated (never a skipped node's surviving relation), and the
                                     principal errors.
                                     --for-plan (a stored id) or --for-plan-file (an exported document,
                                     which is what a sandbox holds) adds coverage: the nodes the change
                                     required, which of them ran, and how each requirement was derived;
                                     an empty one is refused before anything runs, not read as absent.
                                     --no-install-deps refuses a declared-but-uninstalled package by
                                     name, before any subprocess and before pricing, instead of
                                     installing it. data.completion leads data on success and on
                                     failure: at most 4096 bytes summarizing the change, its required
                                     deliverables (built, failed, skipped, missing, stale; coverage
                                     unknown with no plan) and what blocked each, the failing nodes,
                                     which deliverables anything checked (assurance.failed_checks
                                     lists each failed check's kind: a data_test by name, or a
                                     contradicted record by kind, finding and join;
                                     assurance.unchecked_tests lists, at most five with the rest
                                     counted under elided, each passing test whose pass is not
                                     counted, which makes no model asserted: an Elementary test
                                     compiled to its no-results query, package_disabled or
                                     compiled_to_no_results, a freshness SLA still in its grace period
                                     (before_deadline), an SLA pass with inconclusive execution
                                     timing (sla_timing_unavailable), or one judging the run against stored
                                     history dex did not measure, whenever the package is enabled,
                                     history_unmeasured, #1308; on an Elementary release outside the
                                     range from the oldest release the fixture runs to the newest (a
                                     patch above the newest is outside it),
                                     every Elementary test its compiled SQL does not settle is
                                     elementary_release_untested, and elementary_release_unknown
                                     where the release cannot be read, #1445),
                                     what verification
                                     ran and suppressed, the declared obligations by status, and where the
                                     full evidence is, so a truncated read still has the answer.
                                     A plan that touched orchestration (orchestration.vendor set, an
                                     orchestration_yml edit) builds through Dagster (#1726): after
                                     assert_dev_target, --cold-deps, a missing [dagster] extra and an
                                     ejected, plain-dbt or component-less code location are refused
                                     before anything is built or Dagster imported; pricing and the
                                     handshake are a dbt build's; then Dex loads the code location in
                                     the component's dev_build mode on the dev target, in its own
                                     process on an ephemeral instance, and materializes the models
                                     the plan edits and those whose schedule entry it adds or
                                     changes, narrowed by --select (a --select naming none of them, or
                                     given where none is in the dev manifest or the early dbt ls
                                     fails, is refused before any dbt step; the price, the setup and
                                     the build run on an exact selector of the narrowed nodes; a
                                     selection that changed by the build is refused).
                                     data.completion.orchestration then holds the mode
                                     (dev_build, read from each materialization's dex/load_mode), the
                                     run's state, counts, and one record per model (built, skipped,
                                     failed, not_run, not_an_asset, disagrees; the checks passed and
                                     the blocking checks failed); a disagreement between Dagster's
                                     events and dbt's run results is built_unverified
                                     (orchestration_disagrees), and a selected model the run did not
                                     build is built_unverified too (orchestration_not_built); a team's
                                     own asset check and include_metadata do not run. See
                                     references/orchestration.md.
                                     With --verify and a plan carrying a toggle (#1113),
                                     data.verification.toggle judges the built relations' columns from
                                     metadata at the value this build gave the flag: every model when
                                     off (toggle_column_present_when_off, an empty table included),
                                     every producer when on (toggle_column_missing_when_on); the other
                                     value is unchecked (branch_not_built). Each record reaches
                                     data.completion.obligations.
                                     obligations.incremental_replay names each required incremental
                                     model the plan edited: satisfied when a unit test overriding
                                     is_incremental to true passed in this build, contradicted
                                     (incremental_test_failed) when it failed, else unchecked
                                     (full_refresh_only, no_incremental_test) (#1130). A model
                                     declaring partitions is satisfied only where a window test
                                     (both min_date and max_date set) and a watermark test
                                     (neither set) both passed, else unchecked (no_window_test,
                                     no_watermark_test) (#1739). A test inherits vars it does not
                                     override from the root project's own block and global vars
                                     in dbt_project.yml, not from a dependency's block (#1909).
                                     A model whose partitions the plan adds, changes or removes in
                                     YAML alone is listed too (#1903).
                                     obligations.comparison (--for-plan only) holds each required
                                     rewrite to its recorded compare verdict: equivalent or
                                     as_expected satisfied, different or unexpected contradicted,
                                     none unchecked (not_compared, compared_elsewhere) (#1157).
                                     Obligations are listed and never change outcome
dex transform deps                -> install/refresh dbt packages (repo-confined; no warehouse spend)
dex transform export [plan-id]    -> one stored plan as a portable document a second process can check
                                     and apply: every edit's operation, kind, preimage hash, content
                                     hash, content and classification, plus a digest over the whole
                                     plan, reported beside the document because it is the one field
                                     that has to travel by a route the caller trusts. Repo-only, free
dex transform apply               -> applies a plan document in this checkout, with no plan store, no
    --plan-file <f>                  connector, no dbt, no network and no SQL parsing. Content that
    [--expect-digest <hex>]          does not hash to what the document records is refused by path; a
                                     digest that does not recompute is refused; --expect-digest refuses
                                     a document that verifies on its own terms and is not the plan the
                                     caller pinned. Containment and kind placement are re-checked
                                     against this checkout's own surface. A file this checkout edited
                                     first is a conflict, not an overwrite. An empty --plan-file is
                                     refused, never routed to the latest stored plan
dex transform ground [plan-id]    -> what the plan depends on and how finished the answer is:
                                     dependencies, the relations behind them, what could not be
                                     resolved (with file and line), what more than one thing defines,
                                     what nothing defines once the plan lands (missing; each
                                     dependency's defined says plan, project or package), how fresh
                                     the compiled artifacts are, and a fingerprint of the plan, the
                                     source tree, the config, the packages and the engine.
                                     completeness is computed from limits and unresolved, never
                                     asserted, so "depends on nothing" and "resolution did not
                                     finish" are different answers. A missing name does not lower
                                     it: admit on complete and an empty missing together.
                                     Repo-only and free on every connector
dex transform classify [plan-id]  -> what each edit's content contains, from the content and the
    [--edits-file <f>]               operation and never from the declared kind or the filename:
                                     declarative, executable, authority_bearing, data, or unknown, with
                                     the signal that decided it and where it sits. Content that does
                                     not parse is unknown and never declarative. A dependency entry
                                     is executable; dispatch, flags, a profile, a dex guard key, and
                                     an env_var() read are authority_bearing; an env_var() with a
                                     computed name is unknown. Repo-only and free
dex transform preflight           -> what the warehouse will enforce on the next guarded build, read
                                     from the project's rendered profiles.yml rather than from what dex
                                     would write there: the provider-side controls, what each binds,
                                     where each came from, and what this connector cannot be asked for.
                                     binding is false more often than expected, and on DuckDB it is
                                     always false and says why. Free and connectionless
dex transform macro [name]        -> list the shipped dbt macros, or plan scaffolding one into the
                                     project's macro directory (dbt-parse-checked; apply like any plan)
dex transform compare [plan-id]   -> whether a stored, unapplied plan keeps one model's results: each
                                     side compiled in its own project copy with every touched model
                                     inlined, then output names and types, then the exact row multiset,
                                     as counts and never rows. --model picks the model, --map old=new
                                     states a rename, --accept-type states a type change within one family,
                                     --key (or the declared grain) adds per-key counts.
                                     data.status is equivalent, different or not_checked with
                                     data.reason_code; equivalent holds for data.input_scope at
                                     data.compared_at only. Priced before spend on metered connectors.
                                     A plan with a toggle compiles both sides at its on_value
                                     (data.baseline_vars, data.proposed_vars).
                                     The verdict is recorded on the stored plan for apply and a
                                     --for-plan build; a parent whose latest build attempt (ordinary
                                     or --cold-deps, whichever ran last) left it error or skipped is
                                     inputs_unsynchronized before anything compiles, and the detail
                                     names the repair as its own plan, built, then this plan compared
                                     unapplied. A recorded verdict carries inputs_built_by (invocation_id,
                                     generated_at, cold): the latest build among the model's upstream
                                     models, one run, recorded with it; null where no build
                                     attempted them (#1114). baseline_never_built (model_built_at,
                                     rebuilt_after, row_count) is set where an input changed after
                                     the model's last build, so the verdict was computed against a
                                     baseline no build wrote (#1387). A seed or snapshot the plan
                                     changes makes it inputs_unsynchronized only where the proposed
                                     model reads it, through any model upstream; the detail names it
                                     and says to plan it on its own (#1429).
                                     --expect <json> | --expect-file <f> states an intended change
                                     (#1157): added and removed ("none", "any" or {"where": <row
                                     predicate over output columns, which may test a column with
                                     IN (SELECT c FROM <relation or ref()> WHERE ...)>}),
                                     changed_columns and key ("unchanged"). data.status is then
                                     as_expected or unexpected; data.expectation splits added,
                                     removed and changed keys (rows with no key) into matching and
                                     unexpected, names findings (unexpected_added,
                                     unexpected_removed, unexpected_changed_column, grain_not_held,
                                     schema_changed) and up to five unexpected_keys per class,
                                     key columns only through the firewall (a PII key is
                                     withheld); an expectation that does not fit is not_checked
                                     invalid_expectation and is not recorded
dex transform test --scaffold <m> -> plan a unit_tests: skeleton for model <m>: a given block per
                                     ref()/source() input with only the columns <m> reads, typed from
                                     the exploration cache; expect: is an empty stub that fails until
                                     filled in (dbt-parse-checked; apply like any plan). A RANGE frame
                                     with a day or week interval over a date column of one input gets
                                     boundary rows (current day, last included, first excluded, a gap),
                                     named in data.window_boundaries (#1112). A model with an
                                     {% if is_incremental() %} branch gets a second test with the
                                     is_incremental override and a typed `this` fixture, with rows
                                     before, on and after the watermark it read (data.incremental).
                                     A branch holding the partition window gets a third,
                                     test_<model>_window, passing min_date and max_date in
                                     overrides: vars: with rows on both edges of the window (#1739)
dex transform test --mutate <m>   -> measure the tests <m> already has: plant standard analytics
                                     defects in its SQL one at a time, run its own tests against each,
                                     and report which defects nothing caught. Dev-target only, and
                                     every mutant builds as an ephemeral model in a throwaway copy, so
                                     nothing is written to the project and nothing is materialized.
                                     Capped at 20 mutants; --max-mutants only narrows. On a metered
                                     connector the whole batch is priced and confirmed as one number.
                                     Each survivor is compared with the model on the dev data and
                                     labelled equivalent or distinguishable: free and automatic on
                                     DuckDB, --check-equivalence on BigQuery and Snowflake.
                                     --downstream also runs the tests of the models that read <m>,
                                     routed through them as ephemeral models, and reports a defect
                                     only those caught as caught_downstream: on by default on
                                     DuckDB, opt-in and priced into the same batch elsewhere
dex semantic define|update|plan   -> dbt semantic model edits as diffs (fronted by transform);
                                     validated up to and including dbt's own parser; applied with
                                     transform apply like any other plan
dex semantic ossie define|update|plan
                                  -> native Ossie whole-document edits as diffs; limited to the exact
                                     files in semantic.ossie.files, validated as one prospective
                                     layer, and applied atomically with transform apply;
                                     --from-metric-view <file>... [--name] [--into] [--dataset-metrics]
                                     proposes the document from a Metric View file through the Ossie
                                     bridge (#1260), every notice under data.bridge
dex semantic slayer define|update|plan
                                  -> SLayer model files as whole-file diffs; limited to the exact
                                     files in semantic.slayer.models, validated as one prospective
                                     set with SLayer's own model, and applied atomically with
                                     transform apply
dex semantic cube define|update|plan
                                  -> Cube model files as whole-file diffs; limited to the plain YAML
                                     files in semantic.cube.files (JS, globals.py, cube.py/cube.js and
                                     compiled-only files refused by name), validated as one prospective
                                     set with dex's port of Cube's model rules, each cube and view
                                     classified defined, updated or unchanged, and applied atomically
                                     with transform apply
dex semantic databricks define|update|plan
                                  -> Databricks Metric View YAML files as whole-file diffs; limited
                                     to the files in semantic.databricks.files (.sql refused by name),
                                     validated as one prospective set with dex's port of the Metric
                                     View YAML 1.1 rules (unknown keys and fields beside dimensions
                                     refused on write), each view classified defined, updated or
                                     unchanged, applied atomically with transform apply, never deployed;
                                     --from-ossie <file>... [--fact] [--into] proposes views from
                                     Ossie documents through the Ossie bridge (#1260)
dex semantic snowflake define|update|plan
                                  -> Snowflake Semantic View YAML files as whole-file diffs; limited
                                     to the files in semantic.snowflake.files (.sql refused by name),
                                     validated as one prospective set with dex's port of Snowflake's
                                     specification and validation rules (unknown keys, access_modifier
                                     on a dimension and a qualified read naming no member refused on
                                     write), each logical table and derived metric classified defined,
                                     updated or unchanged, applied atomically with transform apply,
                                     never deployed
dex maintain snapshot [--project-only] [--finding <id>...] [--relation <name>...]
                                  -> capture/refresh the known-good baseline in .dex/snapshot.json;
                                     --project-only re-fingerprints only project layers and carries the
                                     existing warehouse baseline and its timestamps forward without opening
                                     a warehouse connection, reporting data.baseline.carried_forward: true;
                                     a cache-pinned snapshot first leaves out each cached relation the
                                     source scope does not reach, which maintain check never lists, then
                                     checks each cached profile against the warehouse's free listing (a
                                     cached relation the listing does not hold is left out of the baseline
                                     and named, relation_gone), the
                                     relation's free table metadata and its last successful dbt build:
                                     a changed schema is pinned from metadata, a profile older than the
                                     build is pinned with refreshed counts, both reported under
                                     data.baseline.profile_check;
                                     each model's declaration (descriptions and config.meta.dex, per model
                                     and per column) is fingerprinted as one hash per field, counted in
                                     transform_layer.declared_model_count;
                                     allowed in values-free mode, where the baseline is stored with
                                     no value read from a table (data.baseline.values: none);
                                     records the commit checked out, the project files it does not
                                     hold, and a digest of the configuration that decides what a
                                     check reads (data.baseline.revision|configuration), which every
                                     drift command compares with now;
                                     --finding and --relation advance only what they name, carry the
                                     rest forward and report both under data.advance;
                                     pins the shape of each JSON column declared a payload
                                     (data.shape_coverage), a scan: on a billed connector the rest is
                                     written, the scan is under data.offer, and until it is confirmed
                                     a shape already pinned is carried forward
dex maintain check                -> sweep every drift axis vs the snapshot; ranked report (read-only;
                                     two-phase on billed connectors: free axes now, one estimate for scans)
  [<objects>]                        narrows every axis; a relation named here is checked whatever it is
  [--include-elementary]             the Elementary dbt package's own relations are left out of the
                                     schema, volume and grain axes and named under data.excluded;
                                     this checks them with the rest (schema, volume and grain take it too)
dex maintain schema [<objects>]   -> structural drift: columns/tables added, dropped, retyped, renamed;
                                     nullability; dangling sources; a model added, removed, or
                                     content-changed since the baseline (metadata, free everywhere);
                                     under semantic.vendor: slayer, the models held to the warehouse
                                     by SLayer's own validate-models rules on dex's metadata; under
                                     semantic.vendor: cube, the cubes and views held to it by dex's
                                     own rules (declared_column_missing|type_conflict|
                                     relation_missing|dependency_dropped); allowed in values-free
                                     mode: data.baseline.values says whether the stored baseline
                                     holds values (none|withheld), and a finding names what it left
                                     out in data.withheld_fields
dex maintain volume [<objects>]   -> freshness drift: row counts that collapsed, emptied, or spiked (free);
                                     allowed in values-free mode, as maintain schema is
dex maintain grain [<objects>]    -> cardinality/identity drift: lost key uniqueness, changed grain, join
                                     fanout, the grains the project declares re-verified, and declared
                                     join arity (SLayer cardinality, Cube relationship) measured
                                     (join_cardinality_exceeded); a baseline join that gained orphans
                                     (join_orphans_increased), and a join declared now that the
                                     baseline never measured, or measured already over the bound,
                                     held to a 20% orphan bound (declared_join_orphans)
                                     (aggregates; gated by --confirm --budget on billed connectors)
dex maintain shape [<objects>]    -> shape drift of a JSON column: a path added, dropped, retyped, or held by
                                     far fewer rows (payload_path_*), against the shape a snapshot pinned;
                                     the rows added since are judged too, per path and per type,
                                     except on a sampled read;
                                     for each column declared meta.dex.payload or a raw log's payload;
                                     data.shape_coverage says which were compared, not_pinned or
                                     unchecked; data.readers on a finding names the models that
                                     read its path, and one nothing reads is low; never a value,
                                     and allowed in values-free mode
                                     (scans the column; gated by --confirm --budget on billed
                                     connectors)
dex maintain semantic [<objects>] -> definition drift and dangling refs (free) + declaration drift
                                     (declaration_added|removed|changed naming the model, column and
                                     field, population/grain/additivity/unit ranked above a description;
                                     on Ossie, SLayer and Cube too, from ai_context.dex / meta.dex and
                                     the primary key as grain, with data.layer: semantic; free;
                                     data.declaration_drift says whether it was checked) +
                                     categorical dimension cardinality change on any model naming its
                                     table (a scan; gated on billed connectors); a compiled-only Cube
                                     definition is compared by content alone (compiled_only_changed)
dex maintain reconcile [<class>]  -> propose the edits that reconcile detected drift, as a stored plan
                                     of diffs tagged mechanical/advisory (applied with transform apply);
                                     --finding <id> and --relation <name> plan only the findings they
                                     name; data.answers lists the findings each plan holds edits for;
                                     a SLayer or Cube layer's own removals as a second plan,
                                     semantic_plan_id;
                                     schema drift the project already reflects gets no edit: its
                                     advisory carries covered {model, findings: [{finding_code,
                                     column, path, plan_id, applied_at}]}, plan_id null where no
                                     applied plan is shown to have made the change (#729);
                                     cardinality advisories distinguish expansion from contraction
                                     using available counts, and flag approximate counts as uncertain
dex maintain verify [<models>]    -> is the project correct right now, no .dex/snapshot.json baseline
                                     required (unlike every subcommand above). The scope is model
                                     names: repeatable, comma-separated, or in one quoted argument
                                     separated by spaces ("a b"), none = every model. Build status:
                                     failed/skipped build nodes (naming the failed cause, walking back
                                     through transitively skipped parents), nodes that warned rather
                                     than failed, and models with no relation in the warehouse. Each
                                     node is judged by the latest dated run that attempted it, across
                                     the project's target path, Dex's artifact directory and the
                                     per-node record each Dex build keeps (dex_node_runs.json), never
                                     by the run results beside the newest manifest; each build finding
                                     names its run (data.run: invocation_id, generated_at, command,
                                     artifact, cold, source, invoked_by, logged, latest) and
                                     data.build_status_runs lists the runs read (#1524).
                                     Row population: row_loss and row_fanout against
                                     each model's driving parent, the FROM-clause relation read out of
                                     the compiled SQL through its CTE chain, naming each join beside
                                     its own key and stating both counts; a fan-out on a model whose
                                     declared grain (declaration, unique or composite test, primary
                                     entity; never the naming guess) the same run proved unique is
                                     capped at low (data.grain_proven), and one through joins with no
                                     readable key (a range or inequality join) at medium
                                     (data.join_key_read: false) (#841); a model with a filter, aggregate,
                                     de-duplication or set operation is never reported for loss, and an
                                     incremental model is skipped (under transform build --full-refresh
                                     --verify, one it rebuilt is compared, except a microbatch model, which
                                     rebuilds only from its begin). A model generated in SQL with no parent
                                     relation is named in notes, and so is one driven off the project's
                                     time spine (a time_spine: config or the metricflow_time_spine name)
                                     or off a model generated in SQL, which supplies anchors rather than a
                                     population and is not compared (#988). A real parent relation missing from the
                                     warehouse is still a warning. Free on metadata alone, and every
                                     count made exact where counting bills nothing; a relation the
                                     warehouse keeps no count for (any view) is priced as one batched
                                     aggregate and returned as an offer beside findings already final.
                                     Grain: the grain a declaration states first, then a unique test,
                                     a unique_combination_of_columns test, a primary entity, or a
                                     naming guess, one source per model; one data.grain_coverage
                                     record per declared key (proven, broken, not_applicable for an
                                     empty relation, unchecked with a reason, not_planned for a key
                                     a higher-ranked source displaced; #1223). Declared facts, checked with
                                     aggregate-only statements: unit_out_of_range (a fraction outside
                                     0..1, a percent wholly inside it, with the observed min and max),
                                     date_format_mismatch (text that is not a date in its declared
                                     format, as a count; #2052),
                                     additivity_contradicted (an additive column the cumulative
                                     detector reads as a running total), population_contradicted (an
                                     excluded value still present, as a count), parent_population_missing
                                     and parent_population_unexpected (a declared population.parent's
                                     keys against the model's, as distinct-key counts), temporal_* (a
                                     declared history contract against the snapshot's versions, as
                                     entity counts, one data.temporal_contracts record per contract;
                                     unchecked with snapshot_not_ancestor or lineage_unavailable where
                                     the manifest does not show the model descending from it),
                                     freshness_exceeded (a time column's declared freshness: its
                                     newest value trails the warehouse's clock by more than max_lag,
                                     or it holds no value; lag in seconds, never a value, one
                                     data.freshness record per declared check, check: max_lag or
                                     deadline; high on a capture basis, medium on business; #1460),
                                     deadline_missed (a declared freshness.deadline passed today, in
                                     its timezone and on a day its days include, with no value from
                                     today in the column; counts only; not_applicable before the
                                     deadline or on an unscheduled day; #1486),
                                     future_values (rows of a time column declared not_future later
                                     than the warehouse's clock plus the tolerance, a date read in the
                                     declared timezone; counts only, one data.not_future record per
                                     column; medium, with freshness_declared where the column's
                                     freshness verdict cannot be relied on; #2053),
                                     raw_log_column_missing, raw_log_key_null and raw_log_load_stale
                                     (a source table declared an append-only raw log: a column either
                                     relation lacks, rows with no record key, and a latest complete
                                     load older than the declared limit or absent (one starting
                                     ahead of the warehouse's clock does not count), counted in the
                                     loads relation alone; one data.declared_logs record per log, its
                                     raw_log and load_freshness halves each satisfied, contradicted
                                     or unchecked with a reason_code; high; #2112),
                                     metric_out_of_bounds (a metric's value over its declared period is
                                     outside its declared limit; one data.metric_limits record per
                                     limit, satisfied, contradicted or unchecked with a reason_code;
                                     high; #2055),
                                     population_delta (a built model declaring no parent, against the
                                     parent dex drafts for it: orphan_keys, missing_parents, empty_rows,
                                     one data.population_delta record per model, needs_decision listed
                                     under completion.obligations.needs_decision; build only, #1228),
                                     each class
                                     priced into the same single offer on a metered connector. Join
                                     contract: every equality join's coverage, rows and distinct keys
                                     apart, one data.join_coverage record per join (satisfied,
                                     contradicted, acknowledged where the config accepts its
                                     finding (#646), not_applicable for an empty input, unchecked with a
                                     reason_code), a side read through a simple WHERE-only CTE measured
                                     over its filtered rows with effective_input on the record (#1085),
                                     and a side grouped by exactly the join's key columns measured over
                                     its groups, with effective_input.grouped_by and
                                     measured.group_rows (#1324); any other filtering or grouped CTE
                                     unchecked as filtered_cte; join_no_match for a nonempty population matching
                                     nothing, join_orphans and join_zero_overlap against the contract or
                                     the stated defaults (an INNER join whose unmatched rows an
                                     assumptions entry or population.filters entry on the driving key
                                     column accounts for is satisfied, its counts kept, with
                                     unmatched_accounted_for naming the entry; #1162),
                                     join_field_all_null and join_field_newly_null
                                     for a column the join supplies that came back all NULL. A project
                                     format with no dbt artifacts has each declared foreign key measured
                                     against its parent, placed through model_relations, one
                                     data.foreign_key_coverage record per key (model, column, to_model,
                                     to_column; satisfied, contradicted, not_applicable, or unchecked
                                     with a reason_code), foreign_key_orphans for any non-NULL value the
                                     parent lacks (#1197); dbt judges these through its own
                                     relationships tests. A project that fails
                                     to compile is reported first and suppresses every other check;
                                     data.suppressed names each finding class that did not run and why,
                                     declared-fact classes (unit, additivity, population,
                                     parent_population, temporal) included
dex maintain coverage [<names>] [--full] [--mutate [--max-models N] [--target <t>]]
                                  -> which project resources the dbt tests reach (#1280). Free and
                                     connectionless on every connector: the manifest comes from a dbt
                                     parse of a throwaway copy of the project, no baseline required.
                                     Sections models, sources, snapshots and seeds hold the root
                                     project's enabled resources (ephemeral models marked); package and
                                     disabled resources, disabled tests and tests on them are counted and
                                     named under excluded. Per resource: own tests by kind (generic,
                                     singular, unit, freshness, monitor) and a severity split of its data
                                     tests other than monitors,
                                     downstream_tests apart (never own coverage; unit tests excluded),
                                     an incremental model's incremental_branch_tests (unit tests that
                                     override is_incremental to true), and columns: documented,
                                     asserted (a generic test attached), unasserted, and
                                     undocumented_tested (listed, never counted). A monitor is an
                                     Elementary history test: it judges this run against earlier runs'
                                     history, asserts neither the model nor any column, and counts
                                     toward no assertion figure. A generic test is
                                     named by the test it applies and its column, never by its node
                                     name, which can carry its arguments. Its macro_digest covers the
                                     SQL of the macros it resolves to, null where the manifest does
                                     not carry it (#2145). data.summary leads: each
                                     ratio is {numerator, denominator, of}, never one blended number.
                                     Selector as on maintain verify, plus source.table, snapshots and
                                     seeds. Capped (25 resources per section, untested first; 12 tests
                                     and 12 column names per resource; 10 downstream names; 25
                                     excluded), every cut in data.elided and notes; --full lifts them.
                                     A project that does not parse is reported first and suppresses the
                                     inventory; with no parse possible the newest manifest on disk is
                                     read and dated (data.manifest.source: artifact). Separate
                                     sections, never blended: each test's last_run status from the
                                     newest building run_results.json (not_run where it did not run;
                                     data.last_run names the invocation and its age) (#1285); each
                                     model's strength, its recorded transform test --mutate score
                                     called fresh, stale (with what changed), missing or untestable,
                                     summarized as counts and score bands (#1284); and declarations,
                                     one record per declared fact with checked_by dbt_test,
                                     dex_verify, both, none or prose (#1283), each naming its
                                     source: dbt, or a native semantic layer's vendor, whose keys
                                     and joins maintain grain judges and whose dex metadata nothing
                                     checks; a fact both declare on one relation is counted once
                                     (#1346). A rendered test is matched to its fact by its claim
                                     id (tests[].claim), an unclaimed one by kind and column
                                     (matched_by); a claim no declared fact states is listed in
                                     declarations.stale_claims and still counts where its kind
                                     and column match, so a rename keeps its coverage (#1498). A
                                     test reaching an Elementary history test checks no declared
                                     fact, whatever its name or claim (#1777).
                                     Columns a singular test
                                     reads are columns.referenced_columns (roles: predicate, join,
                                     aggregation, grouping, projection; the tests that read them),
                                     counted as referenced and referenced_only and summarized as
                                     columns_referenced_only, never added to asserted (#1282); a test
                                     is rendered statically, or read from a compiled manifest on disk
                                     holding it with the same checksum, and data.singular_tests names
                                     each test read in part or not at all with a reason_code. All
                                     free. --mutate refreshes every stale and missing score (#1284):
                                     transform test --mutate per model, in selector order (else
                                     missing first, upstream first), at most 25 per run (--max-models
                                     narrows, never widens; the rest named under refresh.elided),
                                     priced and confirmed once for the batch on a metered connector,
                                     a budget that runs out leaving the rest under refresh.not_run
                                     (reason_code budget); Python and sql_header models are
                                     refresh.skipped for free, and each version of a versioned
                                     model is refreshed by its label; a model with no SQL to plant a
                                     defect in is recorded and reads untestable (reason
                                     no_mutable_sql) until it changes. Dev target only; refused in
                                     values-free mode. Report only: status ok whatever the coverage.
                                     Reviewed for values-free mode without --mutate
dex maintain incidents [<models>] [--invocations N]
                                  -> the incidents the sources hold for the selected models' tests
                                     (#1472), folded by the one lifecycle rule (references/
                                     incidents.md). Sources, in precedence: Elementary's tables where
                                     the package is installed, enabled and uploading, then dbt's
                                     run_results.json. data.sources names each, read, missing or
                                     refused with a reason_code, and an empty data.incidents means no
                                     failure only where a source reads read. Elementary's tables are
                                     read at package releases 0.16.4 and 0.26.1 (any other is
                                     elementary_release_untested). Elementary's read is a run
                                     count, never a number of days: the newest N dbt_invocations rows
                                     (20 by default, 2000 at most), through the query firewall, and
                                     its five statements (plus a first read's profiles) are priced as
                                     one handshake before any runs: on a billed connector the first
                                     call is needs_confirmation having sent no statement. A schema outside
                                     the committed source allowlist is refused before any connection
                                     opens, naming the dex config set that adds it. data.window is the
                                     invocations covered (first, last, count); data.price the estimate
                                     and what it settled at; each incident carries its coverage and
                                     retention bound. A dbt run Elementary also recorded takes its
                                     place in the order, one started after the window follows it
                                     (data.window.after_window, outside the count), and any
                                     other is left out of the fold (folded: false). A selected test
                                     its latest build skipped because a parent failed is named in a
                                     note with the failed node and its run, as maintain verify's
                                     node_skipped reads it (#1659), so an empty list is not read as
                                     healthy. A Dagster check without an evaluation is unobserved.
                                     Matching local dbt invocation results can identify the failed
                                     parent (#1931). Read-only and refused in values-free mode
dex maintain diagnose [<models>] [--invocations N]
                                  -> each open incident on the selected models' tests diagnosed to a
                                     cause (#1475), read as maintain incidents reads them, with the
                                     repository's history handed to the fold. data.diagnoses[] holds,
                                     per incident: range (after the last observed-good run, through
                                     the first observed-bad one; an unobserved run widens it, never
                                     splits it), snapshots (the committed versions of
                                     .dex/snapshot.json that bound it: before, at or before the last
                                     observed pass; after, at or after the first failure; series none
                                     on a project's first day), unseen (the windows no recorded state
                                     covers), and every candidate with the existing check that
                                     answered it (check, finding, evidence as counts). A uniqueness
                                     test failing because the loader delivered a key twice
                                     (duplicate_load) is held with the grain axis on each source the
                                     tested model
                                     reads: key_lost_uniqueness against a bounding snapshot that
                                     proved the key unique, else the declared-claim check
                                     (declared_grain_not_unique). The other owners are answered over
                                     the failing test's lineage at the runs that bound the break
                                     (#1476): source_retyped (the schema axis's column_retyped between
                                     the bounding snapshot and the later one or the live catalog),
                                     project_change (files the commit range touched that the lineage
                                     is built from, then maintain verify on the changed models),
                                     package_upgraded (package-lock.yml's pins at the two commits),
                                     seed_edited (the seed file's git hash at the two commits),
                                     built_before_parent (a parent model built after its child at the
                                     failing run and before it at the last pass, from Elementary's
                                     dbt_run_results, priced with the checks) and source_arrived_late
                                     (#1623: for a failing completeness or freshness test, rows of
                                     the failing run's window, by the test's event time, whose
                                     capture time, the source's loaded_at_field or a column declared
                                     freshness.basis capture, is after that run's start, where none
                                     of the last pass's window landed after its start and by the
                                     failing run, each window the test's own max_lag_seconds
                                     where it names one; ruled out on
                                     arrived_before_run or lateness_unchanged; not_checked on
                                     no_capture_time, no_run_times or window_unknown; six counts
                                     per source, priced with the checks, arrival_offered where only
                                     it does not fit). Each range file has one
                                     owner; same_commit rules project, seed and package out.
                                     verdict is cause, several or no_cause; no_cause
                                     answers with ruled_out and unseen and never names the likeliest
                                     candidate. A confirmed cause's repair is handed to transform
                                     under next_steps, never written. Beside the cause,
                                     semantic_readers (#1478) names the semantic-layer objects on the
                                     failing test's model that read its columns (a semantic model on a
                                     model built from it is not followed), from dbt's semantic layer as
                                     maintain snapshot fingerprints it (repo-only, free): readers
                                     (semantic model, model, kind entity, dimension or measure, name,
                                     column, and a measure's metrics, through every metric built on
                                     them) and unresolved (a member on the tested model whose
                                     expression is computed, a semantic model whose model names
                                     nothing readable, or, on a versioned model, a member whose
                                     version the fingerprint cannot name, version_unresolved;
                                     never guessed). status is read (an empty readers list means no
                                     resolved member on the tested model reads it), absent
                                     (no semantic layer), unreadable (unparsed_files, named in
                                     unread_files; project_unreadable; no_project) or
                                     not_read (no_tested_column, vendor_not_covered). An incident
                                     whose test the latest build skipped because a parent failed
                                     carries a not_checked parent_build_failed candidate
                                     (skipped_by_failed_parent) naming the failed node and its run
                                     from maintain verify's node_skipped (#1659). The checks are
                                     priced as one handshake after the incident read's own.
                                     Read-only; refused in values-free mode
```

### How authored content reaches the engine

The engine has no model of its own; the agent authors the dbt file content and
hands it over via `--edits-file <path>` (or `-` for stdin), a JSON payload:

```json
{"edits": [
  {"path": "models/staging/stg_orders.sql", "kind": "model_sql", "content": "..."},
  {"path": "models/staging/stg_orders.yml", "kind": "schema_yml", "content": "..."},
  {"path": "snapshots/snap_orders.sql", "kind": "snapshot_sql", "content": "..."},
  {"path": "seeds/country_vat.csv", "kind": "seed_csv", "content": "..."},
  {"path": "tests/assert_totals_reconcile.sql", "kind": "test_sql", "content": "..."},
  {"path": "analyses/email_skew.sql", "kind": "analysis_sql", "content": "..."},
  {"path": "models/marts/dim_orders.sql", "kind": "model_sql", "op": "delete"}
]}
```

Beside `edits`, `transform plan` and `semantic define|update|plan` accept a
`declarations` list: per model, what one row is, which rows are in, what each column
is, and the assumptions the model rests on with their evidence. Each is rendered
into the model's existing YAML entry as a `schema_yml` edit in the same plan, and
`edits` may be omitted when the payload only declares models that exist. The plan,
apply and build envelopes then carry `data.decisions`, every assumption declared on
the models the command touched. The plan envelope also carries
`data.declarations.<model>` for every model the plan creates, edits or declares:
`drafted` (facts the `.dex/` cache and the SQL support, each with its evidence),
`declared` (what the post-change YAML says) and `missing` (intent fields nobody
supplied, each also a warning). For measures, warnings name only the missing
`aggregation`, `additivity`, or `unit` fields and group columns with the same
missing fields; the `missing` list keeps its per-column paths unchanged.
`drafted.precedent` says what the project's other models do with each column
that the model filters, branches on or aggregates; `drafted.population_parent`
is the parent dex drafts for a model that declares none (a unique key equal to
the grain, a `relationships` edge, the description's "one row per" noun, the
driving relation, strongest first), labelled `drafted` with its evidence and
never written, with `transform build --verify` measuring the model against it
(#1228); and a
literal compared to a column whose complete cached domain does not hold it is a
warning. On a model that already exists, `contradictions` lists each declared rule
(population filter, grain, declared column, an upstream column's additivity) that
the edit and the post-change declaration disagree on, each also a warning naming
the side that looks stale and both fixes; it never refuses. It reads the cache and
the repository only and opens no connection; a contradicted population cites the
delta row attribution measured, and measures nothing of its own. A model under
`transform.marts_paths` (default `[models/marts]`) whose post-change YAML carries a
declaration also gets `data.semantic_proposal`: the semantic definition the
declaration states in the configured layer, through the one per-vendor derivation
hook (`SemanticDerivationSource`), with `vendor` naming which. Under `dbt` it is a
MetricFlow semantic model (primary entity from a single-column grain, foreign
entities, categorical and time dimensions, measures with their declared
aggregation, and `non_additive_dimension` for a `semi_additive` measure), with every
gap named rather than guessed and no metric ever derived. In a project with a dbt
semantic layer (a semantic model and a time spine) a derivation that passes
MetricFlow's schemas, the metric-input check and dbt's parse of a throwaway copy is
added to the same plan; in one without, nothing is added and the object is ready to
pass to `semantic plan --definitions-file`. The parse is never skipped for a
derivation, whatever `--no-parse` says. Under `slayer` it is a SLayer model file
(`primary_key` from the grain, `many_to_one` joins from foreign keys, saved
measures `<column>_<agg>`), validated by `semantic slayer`'s own checks and read
back through its catalog, then stored as a second plan on the SLayer layer
(`plan_id`, beside the dbt plan; apply both) where its path is already under
`semantic.slayer.models`, and proposed with the `dex config set` that adopts it
otherwise. Under `cube` it is a Cube model file of its own, `<dir>/<mart>.yml`
beside the configured files (`primary_key` on the grain dimensions, other roles as
dimensions, declared aggregations as measures named after the column,
`many_to_one` joins from foreign keys), validated by `semantic cube`'s own checks
and read back through its catalog, and included or proposed on the same terms
against `semantic.cube.files`. Under `databricks` it is a Metric View file of its
own, `<dir>/<mart>.yaml` (the mart as `source`, other roles as fields with a
`date`/`date_time` format on temporal columns, declared aggregations as measures
`<column>_<agg>` with a currency or percentage format from the unit, `many_to_one`
joins from foreign keys with `rely.at_most_one_match` only where the parent
declares that key as its grain), validated by `semantic databricks`'s own checks,
read back through its catalog, and included or proposed on the same terms against
`semantic.databricks.files`; a Metric View has no metadata key, so the population
is only the last sentence of its `comment`. Under `snowflake` it is a logical
table (the mart as a three-part `base_table`, `primary_key` from the grain, a
`time` role as a time dimension and other roles as dimensions, each measure a fact
with declared aggregations as metrics `<column>_<agg>`, `non_additive_dimensions`
for a `semi_additive` one, and a relationship from each foreign key to a parent
table keyed on that column) spliced into the configured file holding the tables
its foreign keys reference and stored as a second plan (`plan_id`), or a view of
its own, `<dir>/<mart>.yaml`, included or proposed against
`semantic.snowflake.files`; a Semantic View has no metadata key, so the
population is only the last sentence of the table's `description`. Under `ossie` it is a dataset (a field per declared
column, `primary_key` on every grain field, declared aggregations as dataset-scoped
metrics `<column>_<agg>`, a relationship from each foreign key to the parent's
field) appended to the configured document holding the datasets its foreign keys
reference, every other byte kept, and stored as a second plan (`plan_id`); where
no configured document can hold it, it is proposed as a document of its own. In
every layer a population is carried as metadata (`config.meta.dex`, `meta.dex`, or
Ossie's `ai_context`, and one sentence in the description)
and never as a filter, since the mart's SQL already enforces it; per model,
`carried` and `not_carried` account for every declared field.
`semantic slayer define|update|plan`, `semantic cube define|update|plan`,
`semantic ossie define|update|plan`, `semantic databricks define|update|plan` and
`semantic snowflake define|update|plan` take `declarations` too, annotating a
model, cube, dataset, view or logical table the payload or the layer defines. A command that takes no declarations refuses a payload
carrying them rather than dropping them. A version of a native dbt versioned
model is declared as `"model": "dim_teams.v2"` and renders into that item of the
model's `versions:` list, every other byte kept (#895); the bare name is the
shared entry every version inherits, a version's file stem is refused naming the
label, a model-level fact stated at the other level is refused (dbt concatenates
a version's lists into the shared entry's), and a fact about an inherited column
is written as dbt's override, the column excluded from the version and declared
as its own entry with the inherited tests carried over. `transform declare [<model>...]` takes the
same payload for models that already exist: it proposes only the measured facts
each selected model does not yet declare, lays the supplied `declarations` over
them field by field, and stores the lot as one capped plan, naming every model it
skipped and why. The full shape, the refusals and
what each field renders into:
[`skills/transform/references/declarations.md`](../skills/transform/references/declarations.md).

`kind` is one of `model_sql`, `schema_yml`, `semantic_yml` (optional on
`semantic define|update`, which imply `semantic_yml`), `packages_yml`,
`macro_sql`, `snapshot_sql`, `seed_csv`, `test_sql`, `analysis_sql`,
`project_yml`, `profiles_yml`, `semantic_document` (optional on `semantic
ossie define|update|plan`), or `orchestration_yml` (`dex_schedule.yml` and a
component's `defs.yaml` under `orchestration.path`, its path written from the
repository root; see `references/orchestration.md`). With `orchestration.vendor`
set, `transform plan` also derives `dex_schedule.yml` from the declarations
whenever the plan edits the dbt project, as an `orchestration_yml` edit in the
same plan, and reports it under `data.orchestration`: one row per entry, the
reference it was compared with, and the entries edited by hand that stand
(`divergences`); an entry Dagster would refuse refuses the plan naming the
model ("Deriving the schedule" in `references/orchestration.md`). The changed
rows come first; a model no trigger reaches is listed under `orphans`, and a
hand-kept trigger outside its freshness window as an `outside_window`
divergence, each with a warning; and each observed source's probe is priced
per tick under its row's `cost` and per day under `probe_cost`, `estimated`
or `unknown` with a reason, `complete` only where every source was priced
("What the plan shows of the schedule it leaves" and "The probe price" in
`references/orchestration.md`). `credits` estimates Dagster+ use over the next
30 days: `materializations_per_month`, and `estimated_cost` in USD where
`orchestration.dagster_credit_price_usd` is set, with a note under `notes` that
ops are not included ("Dagster+ credit estimate" in
`references/orchestration.md`). A plan writing a schedule that holds a
`partitions` entry also writes the shipped `dex_relations_exist` macro into the
dbt project's macro paths, as a `macro_sql` edit in the same plan, where
neither the project nor the plan defines a macro of that name, unless the plan
also edits model SQL other than a partition window rewrite and is not global
already, where it is left out with a warning naming
`dex transform macro dex_relations_exist`, so the downstream impact check still runs; a partitioned
Dagster run reads its models' relations through it before dbt builds, and
refuses a never-built model's run without the `full_refresh` run config over
the whole range ("The first full refresh" in `references/orchestration.md`,
#1740). Such a
plan, and one carrying an `orchestration_yml` edit, runs `dg check defs` on a
throwaway copy of the tree it leaves before it is stored (a plan whose every
edit already matches the tree stores nothing and loads nothing, so its
result says nothing of the code location): a location that does not load
refuses the plan, carrying the component's own reason where the component
refused (Dex's message for the refusal's code, with only identifier-shaped
parameters filled in, since team code in the same process can print the
component's line), naming the file and line with the message withheld where a team's
own file failed, and saying so where `dg` could not start; the
`[dagster]` extra missing refuses it naming the extra and `--no-parse`, and
each edge the component's graph and the derivation's disagree on is listed
under `data.orchestration.graph_disagreements`, a `downstream` entry reached
through one refusing the plan; a test or node where dbt's `tag:` selection and
Dex's held-out rule disagree, as the component's graph file records it, refuses
the plan where it is a refusable case the code location did not have
before the plan (read from a second load of the location as it stood) and
is a note under `data.orchestration.held_out_check` otherwise: where it
already stands, where it is a `tagged_parent` or a `case_variant`, which
never refuse, and where the location before the plan could not be loaded,
when no case refuses (#1886);
`--no-parse` runs neither ("Loading the code
location before a plan is stored" in `references/orchestration.md`). Each edit also has an `op`:
`upsert` (create or update, the default, carrying `content`) or `delete` (remove
the file, no `content`). A delete is a reviewable diff pinned to the file's hash
like any other edit, and it is guarded: the plan is refused if any surviving file
still `ref()`s a deleted model (the offenders are named, with the line). Deleting a
project override of a package model is the exception: where an installed package
defines a model of that name and the project's `dbt_project.yml` after the plan
leaves it enabled, a one-argument `ref()` (or one naming that package) resolves to
the package's model and does not dangle (#1083). So the
post-deletion project is proven free of dangling references before the plan is
stored, and, when dbt is available, the same post-deletion tree is confirmed by
dbt's parser. The guard reads the reference index behind `transform references`,
which is why it sees the two-argument `ref('package', 'model')` form, why a seed's
data rows no longer count as source, and why a reference dex could not resolve
statically *warns* rather than refusing: it may or may not name the deleted node,
and no edit the caller could make would settle it.
Control-flow model compilation requires dbt and a dev profile. Dex compiles a
throwaway copy containing every proposed edit, validates fresh SQL, and keeps the
original Jinja in the stored plan. Compile-time SELECTs are governed through
Dex's query path. `adapter.get_columns_in_relation`, which `dbt_utils.star` and
Fivetran's `fill_staging_columns` call, is answered from Dex's scoped metadata
(names and types, no rows) and counts toward `query.max_statements`; a raw
`DESCRIBE`, `SUMMARIZE` or `information_schema` read stays refused, naming that
method. Direct warehouse handles and other adapter introspection refuse. Dynamic queries share the command ceiling, with partial estimates and
completed spend disclosed. See [dbt projects](dbt-project.md#compiling-authored-control-flow)
and [cost controls](cost-controls.md#queries-discovered-during-model-compilation).

A rename is one plan: `delete` the old model, `create` the new, `update` the
referrers, validated together. `transform rename` generates exactly that plan, and
the rest of the rename's edits with it, so hand-assembling one is now the fallback
rather than the route. Note the two guards read the same index and answer
differently on purpose: a reference dex cannot resolve *warns* on a delete and
*refuses* on a rename. A dangling dynamic ref left by a delete is unsatisfiable,
so refusing would block a legitimate delete forever; the same reference in a
rename's path is satisfiable, because the caller can resolve it by hand and
re-run. The engine validates each edit
(model SQL must be a single read-only SELECT, checked on fresh dbt-compiled SQL
for Jinja `for`/`if` control flow and with Jinja stripped otherwise; YAML must
parse; semantic YAML must satisfy MetricFlow's schemas; a `packages_yml` edit
must carry a `packages:` or `dependencies:` list and targets the project-root
`packages.yml` or `dependencies.yml`; a `macro_sql` edit must hold only macro
definitions and jinja comments and must target the project's macro paths, where
no other kind may go; a `snapshot_sql` edit must hold exactly one
`{% snapshot %}` block whose `config()` names a `unique_key` and a `strategy` of
`timestamp` (with `updated_at`) or `check` (with `check_cols`), whose body is a
single read-only SELECT, and must target the project's snapshot paths; a
`seed_csv` edit must parse as CSV with a named, duplicate-free header and one
field per column on every row, must stay under 5,000 data rows and 1 MiB, must
not name columns that look like personal data, and must target the project's
seed paths; a `test_sql` edit must target the project's test paths and must be
either a generic test definition (only `{% test %}` blocks and jinja comments,
balanced) or a singular test that is a single read-only SELECT once its jinja is
stripped; an `analysis_sql` edit must target the project's analysis paths and be
a single read-only SELECT on the same terms; a `project_yml` edit targets the
project-root
`dbt_project.yml` and must keep a `name`; a `profiles_yml` edit targets the
project-root `profiles.yml` and must reference every secret via
`{{ env_var('NAME') }}`, never a literal), pins it to the sha256 of the file it
would change, computes the diffs, and stores the plan under
`.dex/plans/<plan-id>.json`. Nothing touches the dbt project until an apply.
`packages_yml` is the guarded way to declare dbt package dependencies: a
reviewable diff like any other edit, then `transform deps` (or the automatic
deps step in `transform build`) installs them. A plan installs nothing, and dbt
cannot parse or compile a tree whose declared packages are not installed, so a
plan that needs dbt's parse or a control-flow compile is refused, naming each
missing package and `transform deps`. The check reads the post-edit tree
(#1166): a package the plan's own `packages_yml` edit declares is refused the
same way, with the route spelled out (the `packages_yml` edit as a plan of its
own, applied, `transform deps`, then the rest); a `packages_yml`-only plan needs
no parse and is stored. `--no-parse` (`DexEngine.plan(..., no_parse=True)`,
#1517) stores a plan without starting dbt at all, for a host that must not run
repository-controlled code (Jinja, macros, project hooks) where it authors: it
skips the parse gate (a warning says so, and `data.model_versions` reads
`unchecked` with `parse_skipped`), the parse of a declared mart's derivation
(reported `unvalidated` under `data.semantic_proposal`, left out of the
plan and offered under its `definitions` for `semantic plan` where dbt parses), compilation, and the package check that protects them. Every structural
gate still runs: admission and placement, deletions, the PII and secret guards,
hash pinning and the diffs. A model with Jinja control flow is refused with the
error a missing compile raises, since nothing else can check it; a model that
only lists columns through a macro is checked from its SQL, as where dbt is
absent, with a warning naming it; and a `toggle` contract, whose check compiles
every model, is refused. The caller parses the post-change project elsewhere,
for example a `transform build --for-plan-file` in its sandbox. Installing the packages a project
declares (at the versions `package-lock.yml` pins, where it matches) is not
installing or upgrading a tool. `macro_sql` is how a macro is
repaired or customized by hand; `transform macro <name>` is the scaffolding path
for the macros dex ships. `snapshot_sql` and `seed_csv` bring slowly-changing
dimension capture and small reference tables into the same flow, each confined to
its own path family (`snapshot-paths` and `seed-paths` in `dbt_project.yml`, read
with dbt's own defaults) and each gated by dbt's parser at plan time. A
`schema_yml` edit is accepted beside either one, which is where dbt expects a
seed's column types and a snapshot's tests and docs to be declared. `dbt build`
runs seeds and snapshots natively, so nothing new has to be run after an apply;
a snapshot writes a table and is priced in the cost handshake, while a seed
loads a local CSV, scans nothing, and is deliberately unpriced.

`test_sql` and `analysis_sql` do the same for the two remaining families
(`test-paths` and `analysis-paths`, again with dbt's defaults). A singular test
is an arbitrary SELECT that must return no rows, which is where most
project-specific assertions live, and generic test definitions share the same
directory, so `test_sql` reads the file to tell them apart: a `{% test %}` block
is checked structurally like a macro, anything else is checked like a model. A
singular test naming no `ref()` or `source()` warns rather than refuses, since it
runs against nothing and passes unconditionally. An analysis is held to the same
read-only SELECT even though dbt only ever compiles it, because read-only against
data describes what dex writes rather than what dbt runs. `schema_yml` is
accepted beside each. Neither kind builds a relation and nothing can `ref()`
either, so neither is a node: neither enters the drift baseline, and deleting one
raises no dangling-reference guard. `dbt build` runs a singular test natively and
prices it like any other test; an analysis is compiled by `dbt compile`, never
built, and costs nothing.

**Three different things here are called a test.** Generic tests are declared
inside a `schema.yml` (`data_tests:` on a model or a column). Unit tests are
scaffolded by `transform test --scaffold <model>` into a `unit_tests:` block,
also `schema_yml`. Singular tests and generic test *definitions* are files under
`test-paths`, and those are what `test_sql` authors. `transform test --mutate`
measures all three together, because dbt runs all three and a defect only has to
get past every one of them to ship.

### `transform test --mutate <model>`: what the tests are worth

A passing suite says the tests ran. It does not say they would notice if the
model were wrong, and no count of tests distinguishes the two. This plants one
defect at a time in the model's compiled SQL and reports which ones nothing
caught.

The defect classes are the ones that recur in analytics code: a boundary
comparison flipped to include or exclude its edge, a `WHERE` predicate dropped or
negated, an inner join swapped for a left join or the reverse, a `CASE` branch
removed, a ratio inverted, a window frame bound shifted by one, and `sum`
swapped with `max`.

A window frame's first constant bound moves one step wider. A `ROWS` bound counts
rows; a numeric `RANGE` bound counts units of the ordering value, and its defect
says so. An interval bound (`RANGE BETWEEN INTERVAL '6 day' PRECEDING`) gets two
mutants, one unit wider and one unit narrower, because a calendar window asks two
boundary questions: does the first day it should exclude leak in, and is the last
day it should include still counted. Only the quantity changes; the unit is kept as
written. Each window mutant carries `frame` (`kind`, `side`, `unit`, `from`, `to`,
`last_included`, `first_excluded`), and an interval survivor's `suggested_test`
names the two days a fixture needs rows on, with a gap in the dates so a row-count
frame cannot give the same answer (#1112). Every bound no mutant moved is listed in
`data.unsupported_sites` with a `reason_code` (`non_literal_offset`,
`fractional_offset`, `compound_interval`, `string_offset`, `negative_offset`,
`unknown_unit`, `other_bound_of_mutated_frame`), with a warning, and is never
counted toward the cap: its boundary is untested by the run. `UNBOUNDED` and
`CURRENT ROW` have no offset and are not listed. A model whose only mutable SQL is
such a bound is refused, naming it. Each finding is written as the defect rather than as a diff,
and carries `suggested_test`, because the reader's next action is to write a
test.

**A versioned model.** Each version is its own model, with its own SQL, tests and
record, so a run measures one. `<model>.v<N>`, the label `transform declare`
takes, names that version (#1374). The bare name measures the version an
unversioned `ref('<model>')` resolves to (its `latest_version`, else the greatest
version), with a warning, and `data.model` is always the label of the version
measured. A version the model does not list, a label on a model with no versions,
and a version's file stem (`<model>_v<N>`) are refused for free, the last naming
the label. `--downstream` routes each mutant to the models that `ref()` the version
measured, never to readers of another version.

**Where a mutant lives.** In a throwaway copy of the project, and nowhere else.
Each one is written with `materialized='ephemeral'`, so dbt inlines it into each
test as a CTE and materializes nothing: no relation is created, replaced or
dropped, and there is nothing to clean up afterwards. The run uses `dbt test`
rather than `dbt build`, which is what keeps a failing unit test from skipping
the model and cascading that skip onto every data test attached to it. The
`on-run-start` and `on-run-end` hooks of the project and of every installed
package are stripped from the copy, since dbt is invoked once per mutant and a
hook that grants, audits or uploads should not fire N+1 times; a note names
whose hooks went. A package an absolute or far-climbing `packages-install-path`
puts outside the project is not in the copy, so its hooks cannot be stripped,
and a run where one declares a hook is refused. Where the Elementary package is
installed, the copy also disables its models unless something outside the
package refers to one, and leaves its monitoring tests (anomaly tests,
`schema_changes` and the others that check the package is enabled, and a
project's own test that wraps one of them) out of every run. Where its models must stay
enabled, the copy sets `require_explicit_package_overrides_for_builtin_materializations`
so the tests run under dbt's own test materialization, since Elementary's needs
the hooks that were stripped; where a test materialization in the project still
hands them to Elementary's, the run is refused. Either way Elementary's
materialization handles no test: with the package disabled it hands each one
straight to dbt's, and with the flag set dbt never picks it, so none of its temp
tables or samples are written (#1307).

**What the verdicts mean.** `killed` is a defect at least one test caught, named
in `caught_by`. `survived` is one nothing caught. `rejected` is one the warehouse
refused outright, kept separate because a build would have failed on it anyway
and counting it as caught would flatter the suite. `not_run` is a mutant the
budget stopped. Every verdict is relative to the tests that passed against the
unmutated model, and any test that did not is listed in `baseline.excluded` with
the reason, so a suite measured against its own broken tests cannot read as
clean. An Elementary monitoring test kept out of the run is listed there too,
with status `not_run` and a `reason_code`: `elementary_disabled` where the copy
disabled the package and the test would check nothing, `elementary_history`
where the package stays enabled and the test would read and write its history. A run where nothing passes at baseline is an error, not a clean sweep.

**Equivalent on the dev data.** A survivor is not always a gap in the
assertions. Some mutants produce exactly the model's rows on the data the dev
target holds (an inner join where every key resolves, a window frame no
partition is long enough to reach), and no test over that data could tell them
apart. So each survivor is compared with the unmutated model on the dev target,
and `equivalence` on the mutant carries the answer: `status`, then
`only_in_mutant` and `only_in_baseline` (rows one side has that the other does
not, counted as a multiset, so duplicated rows count), and `mutant_rows` and
`baseline_rows`. Counts only; no row value leaves the warehouse. `equivalent`
means both difference counts are zero, so only a unit test fixture that reaches
the case can catch it. `distinguishable` means the data already differs, so an
assertion over that data would catch it today. Distinguishable survivors are
listed first, then any that could not be compared, then equivalent ones, and
`suggested_test` follows the label: a fixture for an equivalent survivor, an
assertion for a distinguishable one. `not_checked` carries a `reason`. An
equivalent survivor is still `survived` and still counts in `score`, since a
fixture can catch it.

Before any survivor is compared, the unmutated model is compared with itself.
A model that does not reproduce its own output (a `random()`, a uuid, a
`row_number()` over ties) would make every mutant look different from it, so in
that case no survivor is labelled and `data.equivalence.self_check` says
`not_reproducible`. `data.equivalence` also reports `checked`, the
`distinguishable`, `equivalent` and `not_checked` counts, and a `reason` when
the comparison did not run. The comparison is free and automatic on DuckDB. On
BigQuery and Snowflake it is opt-in, with `--check-equivalence`, because it is
spend; `--no-check-equivalence` turns it off anywhere. Other connectors report
survivors as `not_checked` until dex has a verified whole-row comparison for
them.

**Cost.** Free on DuckDB. On a metered connector each mutant is priced as the
statements the warehouse will actually run, by splicing it into each test's
compiled SQL, because a mutant that drops a partition predicate scans more than
the model it came from. The whole batch is one estimate and one confirmation:
`per_table_bytes` names `(baseline)` and each mutant, so the caller sees the
total and the breakdown before anything executes. With `--check-equivalence`,
two more lines join the same estimate: `(equivalence self-check)` and
`(equivalence checks, if every mutant survives)`. The checks are priced as if
every mutant survives, because the suite's strength is not known until the run,
so the settled spend is at most that line. If the confirmed budget runs out
partway, the run stops and the remaining mutants are reported `not_run` rather
than the budget being exceeded. Spend settles per run under
`command: "transform test"` in the ledger, each comparison included.

**The cap.** 20 mutants, and `--max-mutants` may only lower it. Mutants are
ordered round robin across the defect classes, so a capped run on a model with
forty comparisons and one join still tests the join; what the cap cut is reported
in `data.cap.elided`, per class.

**Downstream tests.** A defect ships only if every test in the project misses it,
and the tests that pin what an intermediate model feeds are often on the mart that
reads it. `--downstream` runs those too. Each model downstream of the mutated one
that can carry the mutant is made ephemeral in the same throwaway copy, so dbt
inlines the whole chain into each of its tests, mutant at the bottom, and still
nothing is materialized. The walk is breadth first through the manifest, nearest
models first, capped at 50; it stops on each branch at a node that cannot be made
ephemeral (a snapshot, a Python model, a package's model, a model with a
`sql_header`), since below it every relation still holds the unmutated rows.
`data.downstream.cut` names each such node and why, and `elided` counts what the
cap left out.

Which downstream tests run: the generic and singular tests on the routed models,
listed in `data.downstream.tests`. Two kinds are excluded, each named in
`data.downstream.excluded` with its reason: a unit test on a downstream model,
which reads its fixtures and never the mutant, and a test that also reads a
downstream relation the mutant cannot reach, which would compare the mutant with
the unmutated model and report a catch that a real change would not produce. The
model's own tests are never excluded.

A defect only downstream tests caught is `caught_downstream`, with the tests in
`caught_downstream_by`; `caught_by` stays the model's own tests, and a `killed`
mutant also carries `caught_downstream_by` when a downstream test caught it too.
`score` counts a `caught_downstream` defect as a miss, because it answers for the
model's own suite and means exactly what it meant before downstream tests ran.
`score_with_downstream` counts it as caught, and is null when the downstream tests
did not run. `data.counts.caught_downstream` is always present, zero when off.
Equivalence checks run only for true survivors.

On by default on DuckDB, where it is free. Elsewhere each downstream test
recomputes the chain beneath it, so it is opt-in with `--downstream`, priced into
the same single estimate (each mutant's line grows by the downstream tests it
will run) and confirmed once; `--no-downstream` turns it off anywhere. When it is
off, `data.downstream.reason` says why: not asked for on a metered connector, no
model reads this one, the models that read it have no data test that can see the
mutant, or the routed models would not compile as ephemeral, in which case every
file is put back and only the model's own tests run. A model with no tests of its
own is measurable when downstream tests read it.

**The incremental branch.** An incremental model is two programs, and a mutant
builds ephemeral, so `is_incremental()` renders false and the
`{% if is_incremental() %}` branch is not in the SQL the full build's mutants come
from (#1132). The model is compiled a second time with the branch taken and
`{{ this }}` kept as `{{ this }}`, and its comparisons and filters that the full
build does not also have are planted there: a flipped boundary, a dropped filter
and a negated one. A site both programs share is the full build's. Only the unit
tests that override `is_incremental` to true run the branch, so those, and nothing
else, run against its mutants, and the full build's runs leave them out.
`data.incremental` holds the branch: `tests` (those unit tests), `baseline`,
`mutants` (ids `i01`...), `counts`, `score`, `cap` (its share) and a `reason`
when nothing ran against it. With no such test, every branch mutant is
`survived` without a run, `reason` says why, and `suggested_test` names a unit test
with the override and a `this` fixture. A branch survivor's `equivalence` is
`not_checked`, since the branch reads `{{ this }}`. `data.score` and
`data.counts` stay the full build's, so neither score mixes the two programs;
`data.cap` is the whole run's, and one cap binds both, with the branch's classes
beside the full build's in the round robin. A model whose only mutable SQL is the
branch is measured rather than refused. A model whose only tests override
`is_incremental` runs no full-build mutant: each survives by construction, with
a warning. `data.incremental` is null for a model with no branch, and a model that
is not materialized `incremental` has none, since dbt never runs it.

`seed_csv` is the first kind that puts **values**, not logic, into a reviewable
diff, and a diff goes into git and stays there. So a seed's header is checked
both against the PII detector `explore` profiles warehouse columns with and
against the flags already in the `.dex/` cache. A column at or above the
blocking threshold is refused, and the refusal names the `pii_overrides` entry
that would clear it, never a value ([`pii-policy.md`](pii-policy.md)). On a seed
file the plan creates, a column whose strongest flag is exactly at the threshold
and comes from its header name alone warns with that entry instead, since the
plan authored it; a column a profile flagged, a rewrite of an existing seed, and
any stronger flag still refuse. The
standing limit is worth knowing: dex detects PII from names and types and never
from values, everywhere, so a seed column named `code` full of email addresses
passes this gate.

`project_yml` and `profiles_yml` bring the two
project-root config files into the same plan/diff/apply flow; because they carry
project-wide settings and connection targets, they are gated by dbt's own parser
at plan time, and a `profiles_yml` edit is refused if it (or the file it would
replace) inlines a literal credential, so no secret ever reaches the diff. A
key reads as a credential when its name contains one (`db_password`,
`jwt_token`), and its value is safe only when the whole value is one
`{{ env_var('NAME') }}` reference, with an empty default at most
(`{{ env_var('NAME', '') }}`): a literal beside the reference, a non-empty
default, or a filter or operator after it is refused. A key naming a location
(`private_key_path`, `token_uri`) holds no secret and is exempt.

- `transform init "<name>" --connector <duckdb|snowflake|bigquery|databricks|postgres>`
  bootstraps a dbt project when none exists: `dbt_project.yml`, `models/staging/`
  and `models/marts/`, and a project-local `profiles.yml` with a single `dev`
  target wired to the warehouse dex already knows (`--path`, or `duckdb.path` in
  `.dex/config.yml`). The profile is written owner-only (`0600`), as is any
  `profiles.yml` a later apply rewrites: dex renders only `env_var()` references
  and key paths into it, but it is the file a password gets pasted into. It is strictly additive (any existing dbt project is a
  refusal, so nothing is ever overwritten), and everything created is reported
  as `create` diffs. **Init never defaults the connector**: the DuckDB on-ramp a
  read-only command may take (an explicit `--path`, or a committed config that
  omits `connector:`) is wrong here, because init bakes the connector into the
  generated profile. `--connector` wins, a
  `connector:` already committed in `.dex/config.yml` is accepted (the envelope
  names which source was used), and bare init is an error listing the valid
  connectors. On success init writes `connector`, `dbt_project_dir`, and
  `dbt_target: dev` back to `.dex/config.yml`, so the choice is made once and is
  ambient for every later command. Every connector renders: DuckDB, BigQuery,
  Snowflake, Databricks, Postgres, and Redshift. On BigQuery, `--project <id>`
  names the project explicitly: it wins over a configured or discovered one, and
  init writes the same value to `bigquery.project`.

  `--layered-schemas` opts into per-layer schema routing: init additionally
  scaffolds `models/intermediate/`, the shipped `generate_schema_name` macro
  override, and a `models:` block with `+schema: staging|intermediate|marts`.
  The override composes `<custom schema>_<target name>` (layer first, target
  last), so a dev build lands in `staging_dev` / `intermediate_dev` /
  `marts_dev`; a model with no custom schema falls back to `target.schema`. On
  BigQuery the layer namespaces are sibling datasets in the profile's project;
  on Snowflake and Databricks they are sibling schemas inside the dev
  database/catalog; on Postgres and Redshift sibling schemas in the database;
  on DuckDB schemas inside the target file. The same macro is available to
  existing projects via `transform macro generate_schema_name`.

  Init also runs a content preflight over every namespace the new project
  would build into (the base dev namespace, plus each layer namespace when
  `--layered-schemas` is on): a free, metadata-only listing on every connector
  (never a query, never a warehouse wake-up). A namespace that already exists
  *with* tables or views produces a warning naming it, the object count, and up
  to five object names, because a later build would write alongside that
  content and replace same-named relations; init is the one point where the
  name is still trivial to change. It is advisory by design: init still
  succeeds, an empty or absent namespace stays silent, and when dex cannot open
  a connection the check degrades to a single note (init is credential-optional
  and stays that way). DuckDB's base namespace is exempt, since the dev target
  is the same file as the source warehouse; only the layer schemas are probed
  there.

  `--orchestrator dagster` (#1722) also writes a Dagster Components project
  under `orchestration.path`, as `create` diffs: a `dg` `pyproject.toml`, the
  package `dg dev` loads, the Dex component's `defs.yaml` over the dbt project,
  and an empty `dex_schedule.yml`. With no name it writes that project alone,
  around the dbt project the repository already has, and is refused where there
  is none, and with `--layered-schemas`, `--in-place` or an unknown
  `--connector`. Only `dagster` is accepted. It never overwrites: an existing `dg`
  project at the path is refused naming the adoption route, and is adopted (the
  component's `defs.yaml` is the one file written) once the config commits its
  folder as `orchestration.path`; a component file already in the component's
  folder is refused; a file of a partial earlier scaffold is kept and named. It
  writes no config: `orchestration.vendor` and `orchestration.path` are proposed
  as one `dex config set` under `data.orchestration.config.command`. The files,
  the package name, the target and every refusal:
  [`orchestration.md`](orchestration.md#scaffolding-the-orchestration-project).
- `transform plan` also accepts `--scaffold <table>` (repeatable): a
  deterministic staging skeleton (`stg_<table>.sql` plus per-model YAML with key
  tests under `data_tests:` and PII flags in model and column `config.meta`)
  generated from the `.dex/` cache. A table whose source is declared a raw log
  (`meta.dex.raw_log`, on disk or in the same payload) gets the staging model its
  delete rule calls for and the shipped macros it reads the log with (#2113).
  `data.staging_recipes` has one entry per such table: `table`, `declared_on`,
  `model`, `recipe` (`newest_version`, `latest_load`, `still_present` or
  `latest_slices`), `deletes`, `materialized`, `unique_key`, `macros`,
  `payload_columns`, `payload_paths_unmapped`, `payload_shape` (`baseline` or
  `not_pinned`), `incremental_unit_test` (`written`, `owed` or `not_applicable`)
  and, where deletes are flagged, `deleted_flag`. A raw log that only its column
  names say is one ([Recognized raw logs](#recognized-raw-logs)) is declared first,
  in the same plan, and its entry names the file in `declaration_written`. A declaration the recipes cannot
  serve is refused with `data.reason_code` and stores no plan:
  `declaration_unreadable`, `declared_column_missing`, `payload_path_unsupported`,
  `column_name_reserved`, `source_relation_unresolved`, `loads_relation_undeclared` or `loads_not_separated`. From Python the refusal is
  `RawLogRecipeError`.
- `transform plan` leaves out an edit whose content is identical to the
  file already on disk (#1415): it is not in the diffs, `data.paths`, the
  comparison offer or `transform compare`'s seed and snapshot check, and one
  warning counts and names the skipped files ("N edits match the tree and were
  skipped: ..."). A payload builder can resend a whole feature without its
  unchanged files raising obligations. A declaration whose rendered YAML is
  already the file is skipped the same way. A payload whose every edit matches
  the tree, declarations included, stores no plan: `data.plan_id` and
  `data.plan_path` are null and a note says so, as on `transform declare`. Identical is apply's own
  no-op test (the file read as text), so a CRLF checkout resending LF content is
  skipped too. A delete is never skipped, and neither is a model file the
  payload's `declarations` name: resending a model's SQL beside its declaration
  keeps the model in the plan, where a `--for-plan` build verifies it.
- `transform plan` stamps a model it **creates** with the PII metadata of each
  flagged input column it carries through (`config.meta.contains_pii` and
  `pii_category`, with or without a declaration), and reports every judged
  column under `data.pii_metadata` (#1100): a measuring aggregate is
  `measured`, a constant standing in for a flagged column `redacted`, a hash or
  other expression `unresolved` with a warning, a hand-written mark `kept` (or a
  `disagreement`), and a model that already exists `not_written`. The rule and
  the precedence: [`pii-policy.md`](pii-policy.md#pii-metadata-on-authored-models).
- A declaration renders the built-in tests (`unique`, `not_null`,
  `relationships`) always, and Dex's **generated tests** only where
  `declarations.render_tests` in `.dex/config.yml` turns them on (#1449): `false`
  by default, `true` for every kind this release renders, or a list of test
  names and cadences. Each generated test carries a dbt tag fixed per kind,
  `dex_every_run` or `dex_scheduled`, so an orchestrator selects them with
  `--select tag:dex_scheduled` or leaves them out with `--exclude`. The plan
  lists each one under `data.generated_tests` (`model`, `column`, `test`,
  `cadence`, `claim`, a `variant` where one kind renders several tests on one
  model, and a `status` of `added`, `already_listed`,
  `not_rendered` with its `reason`, or `listed_while_off`). Turning the switch
  off removes no test already written. A list entry this release does not render
  is a non-fatal `unknown_test_kind` config problem. Each kind states the
  connectors it supports (every one `maintain verify` runs its matching check
  on); elsewhere it renders nothing and is `not_rendered` with
  `reason: dialect_unsupported` (#1451). This release renders
  `dex_unique_combination` for a declared grain of two or more columns (#1452),
  on every connector: its `failures` count equals `grain_broken`'s
  `duplicate_count`, a NULL grain value counts as a value, and the test returns
  that count and never a key. It renders `dex_population_filter` (#1453) under
  the column of each `population.filters` list, one test per `includes` or
  `excludes` list, on every connector: its `failures` count equals
  `population_contradicted`'s `contradicting_rows`, a NULL breaks an `includes`
  list and never an `excludes` one, values compare as text where any value or
  the column is text, and the test returns that count and never a value. A
  filter on a column the model's SQL provably does not output renders nothing,
  `not_rendered` with `reason: column_not_output`. `maintain verify` judges a
  filter stating both lists as two rules, one per list. It renders
  `dex_parent_population` (#1454) on the model entry twice per declared
  `population.parent`, one test per `direction`, tagged `dex_scheduled`, on
  every connector: `missing` fails with `parent_population_missing`'s
  `missing_parents` and `unexpected` with `parent_population_unexpected`'s
  `unexpected_keys`, both counting distinct non-NULL keys. The parent is an
  argument written as a `ref()`, and the declaration's `population.filters`
  scope the eligible parents of the `missing` test as `maintain verify` scopes
  them: a filter whose column the parent lacks is skipped (where verify lowers
  its finding to medium, the test fails with the same count). A model-level test
  whose grain or key columns the model provably does not output renders nothing,
  `column_not_output`. It renders `dex_unit_range` (#1455) under each column
  declared `unit: fraction`, tagged `dex_every_run`, on every connector: it
  fails with the count of non-NULL values below 0 or above 1, which equals
  `unit_out_of_range`'s `out_of_range_rows` (a field the fraction finding now
  carries), a NULL never counts, a column holding only NULLs passes where
  `maintain verify` notes it unchecked, and a column that is not a number (text,
  a boolean, a date or time) is checked by neither. A column declared
  `unit: percent` renders nothing, `not_rendered` with `reason: heuristic_only`,
  because `maintain verify`'s percent rule (every value within 0 to 1) is a
  question correct small percentages also raise. It renders `dex_date_format`
  (#2052) under each text column declaring `date_format`, tagged `dex_every_run`
  and named by its claim, on every connector, with `format` as its argument: it
  fails with the count of non-NULL values that are not a date written that way,
  which equals `date_format_mismatch`'s `mismatched_rows`. Neither side calls a
  warehouse's date parser, so an impossible date, a one-digit month and
  surrounding space fail alike everywhere. An unsupported format, or a column
  known not to hold text, is refused; a type the plan cannot read is a warning.
  A listed `dex_date_format` whose claim the declared format no longer gives is
  `retired`, or kept `stale`, `reason: date_format_changed`, with `kept`, as a
  changed freshness is below. It renders
  `dex_join_coverage` (#1456) on the model entry for each INNER join a
  `references` requires (a key column declaring a `references` that names the
  joined model, read by `maintain verify`'s own `join_policy`), tagged
  `dex_scheduled`, on every connector: the plan reads the join from the model's
  SQL as it leaves it (each `ref()` and `source()` standing for its relation)
  and writes its inputs as arguments, `child`/`child_columns`,
  `parent`/`parent_columns`, and the `child_where`/`parent_where` filters the
  model applies before joining, in the connector's dialect; its `failures`
  count equals the join contract's `unmatched_rows`, a NULL key is left out
  unless the key column is declared `null_rule: never` (`null_keys:
  unmatched`), a duplicated parent key multiplies nothing, and the test returns
  that count and never a key. A required LEFT join to a parent the model
  filters first renders it too, since `relationships` reads the whole parent;
  one to the whole parent renders nothing,
  `not_rendered` with `reason: covered_by_builtin`; a key conversion, a grouped
  side, a RIGHT or FULL join, a side that is no `ref()` or `source()` or a
  filter that does not transpile is `join_shape_unsupported`; SQL holding other
  Jinja, or not parsing, is `join_unread`, once per declared `references`; and a
  listed `dex_join_coverage` whose join the SQL no longer writes is reported
  `stale` (`reason: join_not_in_model`) with a warning, and never removed. It
  renders `dex_referenced_key` (#1457) under each parent column a `references`
  names, in the **parent's** YAML entry, tagged `dex_every_run`, on every
  connector: the references read are every one in the project as the plan
  leaves it whose child or parent the plan declares, one test per parent column
  however many children name it, its `data.generated_tests` row carrying the
  parent as `model` and the children under `referenced_by`. It fails with the
  count of rows repeating a non-NULL key (rows beyond the first of each), NULLs
  being no key, and returns that count and never a key. A parent whose declared
  grain is exactly that column, or whose column already lists `unique`, renders
  nothing, `covered_by_builtin`; a project model with no `models:` entry, a seed
  or a snapshot renders nothing, `parent_undeclared` (Dex does not create an
  entry to hold a test); a package's model, or an override its package
  documents, renders nothing, `parent_in_package`. `maintain verify` holds the
  same fact only through its consequence, `row_fanout` on a child joining the
  parent, which has other causes, so the parity harness holds the two in that
  direction alone. `transform declare <parent>` proposes the test where the
  parent owes nothing else. It renders `dex_temporal_contract` (#1458) for each
  measure a declared `history` names, a model-level test tagged `dex_scheduled`
  on every connector, its `data.generated_tests` row naming the measure as
  `variant`: it fails with the count of entities whose column disagrees with the
  value the snapshot's versions and the declared policy give, derived and
  excluded as `maintain verify` derives and excludes them, so each count is the
  `mismatched_entities` of one `temporal_*_mismatch` finding, and returns that
  count and never a key. A measure verify would leave unchecked renders nothing,
  with verify's reason, in verify's order: `snapshot_not_ancestor` (the model's
  `ref()` lineage as the plan leaves it does not reach the snapshot),
  `lineage_unavailable` (an unresolved `ref()`, a macro that may read a
  relation, or a node the graph cannot read), `hard_delete_records` (the
  snapshot's `hard_deletes: new_record`, from its `config()`, YAML entry or
  `dbt_project.yml`), `snapshot_config_unread` (the plan's own reason: that
  config, or `snapshot_meta_column_names`, is an expression), then
  `policy_missing`; `column_not_output` as for every kind. The `population` and
  `time_provenance` assertions render no test. It renders `dex_freshness`
  (#1460) under each column declaring `freshness` (the column with role
  `time`), tagged `dex_every_run`, on every connector, with `max_lag_seconds`
  as its one argument and the basis as its `data.generated_tests` `variant`
  (part of the claim, not an argument): it fails with one row when the column's
  newest value trails the warehouse's clock by more than the lag, or when the
  column holds no value (an empty model, a column NULL on every row). It counts
  the rows within the limit, never computing the newest value or the lag, and
  returns `1` and the limit, so dbt's `failures` equals `freshness_exceeded`'s
  `stale`. `maintain verify` reports the lag in seconds, except on a column that
  looks like personal data, which it judges by the same count with the lag
  withheld (`lag_withheld`). Both sides read the warehouse's clock
  in one statement, as whole epoch seconds with a timestamp carrying no time
  zone read as UTC, so a value exactly at the limit passes; a column that is no
  date or timestamp errors the test and is `unchecked` (`not_temporal`) in
  `maintain verify`. A listed `dex_freshness` whose claim the column's declared
  freshness no longer gives (its `max_lag` changed, or was dropped for a
  `deadline`, which renders no `dex_freshness`) is retired (#1551): the same
  `schema_yml` edit that renders its replacement removes it, `status: retired`
  with `replaced_by` naming the new claim, where it is exactly as Dex rendered
  it (claim and nothing else) and the replacement is listed. Otherwise it is
  `stale`, `reason: freshness_changed`, with a warning and `kept`
  (`customized`, `no_replacement`, `shared_yaml`, `unspliceable`), and stays;
  a change of `basis` alone keeps the listed test, which behaves the same. It renders
  `dex_continuity` (#1461) under each column declaring `continuity` (the column
  with role `time`, `{grain, by}`; `grain` one of `second`, `minute`, `hour`,
  `day`, `week`, `month`, `quarter`, `year`, default `day`, `week` the ISO week;
  `by` key columns, default none), tagged `dex_scheduled`, on every connector,
  with `grain` and `by` as its arguments and the grain as its `variant`: it fails
  with the number of gaps, a gap being a run of buckets at the grain holding no
  row between two buckets holding rows, per value of the `by` columns, and
  returns that count and never a date or a key. An edge is never a gap. Each
  value is bucketed in UTC from its whole epoch seconds (calendar grains through
  its UTC day's civil date), with no date spine; a column that is no date or
  timestamp, and a grain finer than a day on a date, error the test. It has no
  `maintain verify` twin: the parity harness holds it to fixture pairs stating
  the exact failure count, on every connector it runs. A `by` column the model
  provably does not output gives `column_not_output`; a `continuity` off a
  `role: time` column, or `by` naming the time column, is refused. A listed
  `dex_continuity` whose claim the declared grain or `by` no longer gives is
  retired the same way, or kept `stale`, `reason: continuity_changed`, with
  `kept`. Each is read from the entry as the plan leaves it, so a version that
  overrides an inherited column retires the copy of the shared test it carried
  into its own entry, and the other versions keep theirs. It renders
  `dex_not_future` (#2053) under each column declaring `not_future` (the column
  with role `time`; `true`, or `{timezone, tolerance}` with either or both),
  tagged `dex_every_run`, on every connector, with `timezone` and
  `tolerance_seconds` as its arguments where stated: it fails with the number of
  rows later than the warehouse's clock plus the tolerance, equal to
  `future_values`'s `future_rows`, and returns that count and never a value. A
  date is held to the zone's date and a timestamp with no zone to its wall clock
  (UTC where none is stated). A date column with no `timezone` is refused where
  the plan reads the type and warned about where it cannot, and errors the test.
  A listed one whose zone or tolerance changed is retired the same way, or kept
  `stale`, `reason: not_future_changed`, with `kept`.
  The plan writes each
  kind's generic test macro as a `macro_sql` diff where the project defines none; a `macro_sql` file may hold
  `{% test %}` blocks beside its macros, as dbt reads them from macro paths.
  Each generated test the YAML holds once the plan lands (`added`,
  `already_listed`, `listed_while_off`) carries a per-production-run `cost`
  (#1462): `estimated`, with the `estimate` in the connector's unit and the
  `relations` it reads, or `unknown` with a `reason` and never a guess.
  `data.generated_tests.cost` holds the basis (`prod`, `paradigm`, `unit`,
  `note`, `read_at`, each relation's `rows` and `bytes`) and `per_run`, the
  `dex_every_run` and `dex_scheduled` totals apart, each `complete` only where
  every test of the cadence was priced. A relation is the model's alias in
  `<connector>.prod`, its custom schema as dbt names it there, a view read as
  the tables its manifest lineage names (`through`); only catalog
  metadata is read, unasked only where reading it is free.
- A declaration also writes an observability vendor's **monitors** where
  `monitors.vendor` in `.dex/config.yml` names one (#1482; unset by default,
  `elementary` the one vendor). A column declared with role `time` becomes the
  `timestamp_column` of `elementary.volume_anomalies` and
  `elementary.freshness_anomalies`, model-level tests in the same YAML entry
  and plan as the declaration, each with no training setting of Dex's choosing
  and carrying `config.meta.dex.monitor` (`vendor`, `from`: the declaration
  field) and the `dex_monitor` tag. Several time columns give a
  `freshness_anomalies` on each and no `volume_anomalies`
  (`ambiguous_time_column`); none gives neither (`no_time_column`). A declared
  `population.filters` is written as each monitor's `where_expression`
  (#1483): `includes` as `<column> in (...)`, `excludes` as `(<column> not in
  (...) or <column> is null)` (no NULL arm where the column declares
  `null_rule: never`), joined with `and`, each part holding an `or`
  parenthesised, since Elementary appends it to its time-bucket filter with a
  bare `and`. Literals are typed as declared, with no cast, text escaped as
  the `dex_population_filter_literal` macro escapes it on the connector, so a
  list in another type than the column's can fail or, through an implicit
  conversion, change which rows are counted; the column is quoted as the
  adapter quotes it where it must be (`quote: true`, a reserved word, not a
  plain identifier; BigQuery and Snowflake read their own reserved words, and
  Snowflake's only with `quote: true`). A filter that cannot be written (its
  column not output, a list mixing text with numbers or booleans, a Jinja
  delimiter, a line break, a rule with no connector) withholds the model's monitors
  (`filter_column_not_output`, `filter_unwritable`), and the marker gains
  `filter: population.filters`. A stale monitor's row says what `changed`
  (`timestamp_column` or `where_expression`) and, where only the
  `where_expression` did, the current one's `replacement` status, so the note
  asks for removal only once the current one is listed. A column declared
  with role `dimension` becomes an `elementary.dimension_anomalies` (#1484),
  one per column with `dimensions: [<column>]` and the model's one time column
  as `timestamp_column`, never one listing several, since the package groups
  a `dimensions` list by the columns' combination: only where the exploration
  cache's `distinct_count` for the model's built relation is at most 20
  (`DIMENSION_MAX_DISTINCT`, inclusive, written into the marker as
  `max_distinct` and named in the decision's `detail`). Read, never measured:
  over the bound is `domain_too_large` with the count, no cached count is
  `not_profiled` with the `explore profile` that would supply one (named in a
  warning too), a name several cached relations match is `profile_ambiguous`,
  and a column the cached profile flags as personal data at any confidence
  (after `pii_overrides`) or the YAML marks is `pii_flagged` at any domain,
  with no count reported. No time column, or several, withholds it as it
  withholds `volume_anomalies`. Its row adds `bound`, `distinct_count`,
  `distinct_count_exact`, `profile` (`identifier`, `profiled_at`) and, where
  the cache could not say, `command` and `detail`; its `column` is the
  dimension column. A stale one says `changed: dimensions` with its `cause`
  where the column no longer qualifies, and one whose column the cache no
  longer counts stays `already_listed`. A hand-written `dimension_anomalies`
  on the same one column is `hand_written`; one grouping by several columns
  is another monitor. A column declared `unit: fraction` or `unit: percent`
  (#1485), and a column declared role `measure` with an `additivity` (#1591),
  becomes an `elementary.column_anomalies` listed under that column, with the
  model's one time column as `timestamp_column` (none or several withhold it
  as they withhold `volume_anomalies`) and an explicit `column_anomalies`
  list: `[min, max]` from the unit; `[zero_count, average, sum]` from
  `additive`, `[min, max, average]` from `semi_additive` and `[average]` from
  `non_additive`, so `sum` is never written on a measure that does not add.
  A column both rows reach gets one test whose list is the union in the
  package's monitor order (`COLUMN_MONITOR_ORDER`). Its marker carries
  `sources` (each declaration field with the monitors it gave), its row
  carries the same as `sources[]` and the column as `column`, and its
  decision names the column in `decision` and `chosen` (`column_name`,
  `column_anomalies`), the first field as `field` and every field as
  `fields` where there are several. A measure with no additivity, an
  additivity on a column that is not a measure, any other unit, a column not
  output (`column_not_output`), and a column flagged as personal data by the
  YAML, the cached profile or an unprofiled name (`pii_flagged`) give none. A
  column whose cached profile types it as non-numeric gives none either
  (`not_numeric`, #1670): the package's numeric monitors compute no metric
  on it, and its row names the cached type, the profile that typed it and
  the `explore profile` that would refresh it (`data_type`, `profile`,
  `command`). A numeric type that Elementary 0.26.1 does not list for the
  connector (DuckDB `VARINT`, Snowflake `DECFLOAT`, ClickHouse 128-bit and
  256-bit integers and `BFloat16`) gets none for the same reason, as
  `type_not_monitored` (#1689), with the same row fields. A column the cache has not profiled is still written: its row
  carries the `explore profile` that would settle its type (`command`,
  `detail`) only where the type is unsettled, and the `profile` it has
  (`profile`) where a profile exists but carries no count. A
  hand-written `column_anomalies` under the same column with the same
  `timestamp_column` is `hand_written`, whatever its list; a Dex-written one
  is stale with `changed: column` and a `cause` where the column no longer
  gives one, or `changed: column_anomalies` with the current `monitors` and a
  `replacement` where the list moved. A time column whose `freshness` declares
  a `deadline` (`HH:MM`, with a required IANA `timezone` and optional `days`,
  #1486) gives an `elementary.data_freshness_sla` on the model with that
  `timestamp_column`, `sla_time`, `timezone` and, from `days`, `day_of_week`
  as Elementary's full day names; a `max_lag` is never read as a deadline and
  alone gives none. It is `release_unsupported` below Elementary 0.23.1, which
  first ships the test, and `sla_filter_quote` where a population filter value
  holds a quote on BigQuery, Snowflake, Databricks or Redshift (the package
  repeats the `where_expression` inside a message literal, and its re-escaping
  breaks the `\'` those connectors take); a hand-written one on the same `timestamp_column` is
  `hand_written` whatever deadline it states, and a Dex-written one is stale
  with `changed: deadline` where the deadline moved or was removed. On a
  `business` basis column the plan writes it and warns: the test needs a value
  from today, which a load of the previous day's events never holds. Nothing is
  written unless the package is installed (or the plan adds it) and the
  repository's `dbt_project.yml` enables `models: elementary` on the production
  target, read with `target.name` replaced by `dbt_prod_target`: a literal, an
  absent setting (enabled) or a test of `target.name` against literals is read,
  and anything else, or a per-target test with no `dbt_prod_target`, is
  `unknown`. Disabled or unknown, each monitor is `not_rendered`
  (`package_not_installed`, `production_disabled`, `production_unknown`) and one
  warning says why. A hand-written monitor of the same test (and, for
  freshness, the same `timestamp_column`) is `hand_written` and left as
  written, its `where_expression` included; one Dex wrote that the declaration
  no longer gives (another time column or `where_expression`) is `stale` and
  never removed. `data.monitors` holds `vendor`, `package` (`status`,
  `release`), `production` (`status`, `reason`, `prod_target`, `expression`),
  `counts` and `monitors[]` (`model`, `test`, `column`, `arguments`, `field`,
  `status`, `reason`), and is absent when the setting is unset. Each monitor Dex
  wrote is a `data.decisions` entry read back from the YAML, with `monitor` and
  `field` and no `column`, so it settles no change-scope entry. Monitors are not
  generated tests: `declarations.render_tests` does not govern them and no
  per-run estimate prices them.
- The same setting writes Elementary's **PII tag** (#1487). With
  `monitors.vendor: elementary` and the package installed (or added by the
  plan), every plan, with or without a declaration, tags each column a model it
  writes marks as PII in its YAML (any key a reader accepts, at any confidence)
  in `config.meta.tags`, the model in `config.tags` (both appended to tags
  already there), and adds `disable_samples_on_pii_tags: true` under `vars:` in
  `dbt_project.yml` as a `project_yml` edit, so the project's own tests keep no
  sample of those columns. A plan that rewrites an existing model's SQL gets
  the tags but not the switch (`withheld`, warned): a `dbt_project.yml` edit
  would stop that rewrite's refactor comparison and downstream impact check,
  and `transform declare` adds it in a plan of its own (`fields.pii_tags.switch`).
  The tag is `pii`, or the first entry of the project's `pii_tags`, both vars
  read as the project's own tests read them: a block keyed by the root
  project's name wins over the global one, and a block keyed `elementary` is
  not read. A `pii_tags` written as one string is warned, since some releases
  (0.23.0 among them) match a model's tags against its characters.
  Written models are those whose SQL the plan writes, those it declares and
  those whose YAML entry it changes; `transform declare` proposes a model whose
  only owed change is the tag (`fields.pii_tags`). A `false` under `pii`,
  `contains_pii` or `is_pii` wins over a `pii_category` beside it, a tag in any
  place the package reads (`tags`, `config.tags`, `meta.tags`,
  `config.meta.tags`, any case) is `already_tagged`, a column with a top-level
  `meta` and no `config.meta` is `not_written` (`top_level_meta`), and a switch
  the project sets is kept as written (`set_off_by_project`, `unread`, each
  warned). A warning states that every test on a tagged model, the project's
  own included, keeps no sample of its failing rows, and another says where the
  installed release reads less. `data.pii_tags` holds `vendor`, `tag`,
  `tag_source` (`default`, `pii_tags`), `switch` (`var`, `status`: `added`,
  `already_on`, `set_off_by_project`, `unread`, `withheld`, `not_written`;
  `path`),
  `release`, `rule` (`none` before 0.19.2, `model_tags_only` from 0.19.2 to
  0.19.4, which read no column's `config.meta.tags`, `model_and_column_tags`
  from 0.20.0, `unknown`), `sampling`, `counts` and `models[]` (`model`,
  `path`, `model_tag`, `columns[]` with `column`, `version`, `status`,
  `reason`), and is absent where the setting is unset, the package is not
  installed, or no written model has a marked column.
- `transform plan` reports the **row-population consequence** of an edit to a
  model that already exists, under `data.row_attribution`. Validation proves an
  edit is well formed; this is the only plan-time check that asks whether it
  behaves the same. In scope is everything that can change which rows enter a
  model: `WHERE`, `HAVING` and `QUALIFY` predicates, a join added, removed or
  retyped between inner and left, a swapped driving relation, and `DISTINCT` or
  `GROUP BY` changes. Out of scope, and silent by construction rather than by
  filtering, are column expressions, aliases, casts and ordering, none of which
  can move a row.

  Each change is measured by applying it, alone, to the prior model and counting,
  so a delta belongs to one change rather than to the edit as a whole. That
  matters because a ticket routinely *requires* a row-population change, and a
  net figure cannot tell a requested change from a silent side effect. The
  whole-model net is reported alongside, measured on the authored model rather
  than summed from the parts; when the two disagree the changes interact and
  `interacts` says so, because isolated counterfactuals do not compose.

  **This is a warning and never a refusal**, and the plan is built and stored
  before any of it runs, so nothing here can stop a plan from existing. Naming a
  change is free and opens no connection, so it always happens. Measuring one is
  a `COUNT` aggregate over the relations the model already reads, free on DuckDB
  and spend elsewhere, so counting runs unasked only on DuckDB; on a billed
  connector it needs `--attribute-rows` and then goes through the ordinary
  estimate and `--confirm --budget` handshake, with the priced ask returned
  beside the stored plan so a confirmed re-run measures without re-planning.
  `--no-attribute-rows` turns counting off anywhere.

  Every counting statement is one `SELECT COUNT(*)` over the model, cleared by
  the query firewall like any agent-authored SQL, so the model's parents must be
  profiled and the PII policy applies (a count projects no column, so a filter
  over a flagged column is still attributable and no value crosses the envelope).
  Nothing is materialized and no relation is created. Static `{{ var() }}` calls
  with a scalar value in `dbt_project.yml` (or a scalar default argument) are
  resolved in place; a change dex cannot isolate or measure reports
  `attributed: false` and names why: macro-generated SQL, a jinja statement
  block, an unresolved or non-scalar `var()`, a renamed or added CTE that cannot
  be paired with a prior scope, a changed set operation (a `UNION`, `INTERSECT`
  or `EXCEPT`, or a scope that becomes or stops being one), whose branches are
  not compared, a relation absent from the cache, or a counterfactual that is
  not valid on its own because it depends on something else in the same edit.
  Authoring a model that does not exist yet produces no findings and opens
  nothing.
- `transform plan` raises two **advisory warnings about the shape of what was
  authored**, both free, both static, and neither able to refuse a plan. The
  first compares the authored SELECT list against the columns the model's
  `schema.yml` declares, in both directions: a declared column the SELECT does
  not produce, and a produced column the declaration does not name. A model with
  no declared columns has no contract and produces nothing. A `*` or `t.*` is
  followed through the statement's CTEs, subqueries and joins (a semi or anti join
  adds nothing, `EXCLUDE`/`EXCEPT` removes its columns), then to a `ref()`'d
  model's own SQL as the plan leaves it, then to the cache's profile, which any
  divergence warning resting on it names, since a profile can be stale. A model
  the plan changes is never read from the cache. A SELECT list that still cannot
  be resolved says which case it was (a `*` over a relation with no single
  profile, a macro standing in for a column, an unaliased expression, a set
  operation, a `RENAME`, a table function, SQL that did not parse) rather than
  guessing, and an *aliased* macro call is resolved by its alias. The same read,
  with no cache, checks a declaration's columns against the model, so a
  declaration naming a column absent from `final` is refused as it is for a direct
  SELECT list. The declaration is read with this same plan's
  own `schema.yml` edits overlaid, so a model and its documentation edited
  together are compared against each other rather than against a stale file.

  The second reads a **house convention out of the project's own models**: an
  authored model exposing a raw foreign key where its siblings all resolve the
  equivalent key to a descriptive attribute. Siblings are the models sharing the
  authored one's folder and its layer prefix, widening to that prefix
  project-wide when the folder is too small to hold a precedent. At least three
  of them must resolve a key of the same id-suffix shape and none may pass one
  through, since one counter-example is enough to say the house has not settled
  the question (a fact table beside the dimensions is that counter-example, and
  a `*_key` convention says nothing about a `*_id`). A key naming the model's
  own entity is its identity, not a foreign key. And the project must hold a
  parent to resolve against, because the fix is a `ref()`. The warning names the
  siblings and the parent so the inference can be argued with.

  Both read the project as this plan will leave it, so models authored together
  inform each other, and both judge only what the plan authors: an existing
  violation elsewhere in the project is not this plan's warning. The convention
  check is the only one dex raises on a style judgment rather than on a fact,
  which is why it is the only one a project can decline:
  `conventions.resolved_keys: false` in `.dex/config.yml`, named in the warning
  itself.
- `transform apply [plan-id]` re-hashes every file first. A file edited by a
  human after the plan was made is a **conflict**: nothing is written, the
  divergence is returned as diffs with `needs_confirmation`, and only an explicit
  `--confirm` overrides it. A stored plan whose change scope records an
  undeclared population change is refused before anything is hashed (#1230),
  naming each change under `data.undeclared_population_changes`; an assumption
  naming its column, or `--accept-population-change "<reason>"` recorded on the
  plan, settles it. An apply is all-or-nothing across the whole plan: one
  conflict refuses the set, so the clean edits beside it do not land either. The
  stored paths are re-checked against the project format's editing surface at the
  same time, and a path outside it is refused outright rather than surfaced for
  confirmation, since nobody can accept a write into a region the format says it
  does not own. With no plan id it
  applies the latest unapplied plan of any kind (semantic plans included; `emit
  dbt` remains the semantic-scoped spelling). `transform plans` lists what is
  stored, pending and applied.
- **No plan id names the plan; an empty one is refused.** `transform apply`,
  `export`, `ground`, `classify` and `compare` all read a missing id as the
  latest unapplied plan, and each says which one it picked: `data.resolved_plan`
  is `{plan_id, intent, created_at, resolved_from: "latest_unapplied"}`, beside
  `data.plan_id`, and one `warnings` line names the same plan, on a refusal
  raised after the pick too (a containment refusal on apply, a plan with no
  baseline on compare), where a host calling the engine in process finds it as
  the exception's `resolved_plan`. An explicit id carries neither. An id given but empty or blank (`apply ""`, which is what
  `apply "$(dex transform plan ...)"` passes when the plan failed) is refused
  with `reason: request` before the store is read, and so are an empty
  `--plan-file`, `--for-plan` and `--for-plan-file`, because reading any of them
  as absent does something the caller did not ask for (#1103). An unquoted empty
  substitution leaves no argument at all and cannot be told from an omitted one,
  which is why the resolution is always named.
- **A commit of what dex wrote credits Dex.** dex never commits, so an apply
  that wrote at least one file, from the store or from `--plan-file`, hands the
  credit to whoever does: `data.commit_trailer` is
  `Co-authored-by: Dex <dex@exmergo.com>`, the last paragraph of that commit's
  message. The forge credits the account with that email verified. An apply
  that wrote nothing, or stopped at `needs_confirmation`, carries no trailer.
- **A plan can leave the process that made it.** `transform export` returns the
  stored plan as a document, and `transform apply --plan-file` applies one in a
  checkout whose plan store has never seen it. That path needs a repo root and
  nothing else: no store, no connector, no cache, no dbt, no jinja, no SQL
  parser, no network. The only repository-controlled content it reads is
  `dbt_project.yml`, parsed with YAML's non-constructing loader, so it can learn
  where files may live.

  The document carries a digest, and what that digest is worth is stated rather
  than implied. It proves the document is internally consistent: recompute every
  content hash from the content carried, recompute the digest from those, and a
  byte changed anywhere fails. **It is not a signature and cannot be**, because
  anything that can rewrite the content can rewrite the digest beside it. The
  caller closes that gap by carrying the digest across the boundary by a route it
  trusts and passing it as `--expect-digest`, which is the one check that catches
  a document re-signed after the fact. A digest presented as tamper-proof is
  worse than no digest, since it invites skipping the pinning that does the work.

  Containment and kind placement are re-checked against the applying checkout's
  own declared surface rather than trusted from the document, for the same reason
  the preimage hashes are re-checked: the document is an artifact that crossed a
  boundary, and what it was validated against is not what it is being written
  into. Both are hard refusals, and `--confirm` does not reach them; confirmation
  is the handshake for a human edit somebody can look at and accept.

  `transform ground` and `transform classify` are the other two halves a caller
  needs before it decides: what the plan depends on and how complete that answer
  is, and what its edits actually contain. Both are repo-only and free. See
  `references/host-integration.md` for the whole seam, including the
  conformance vectors shipped for a consumer to assert its own reader against.
- `transform build` accepts `--target`, `--select` (one or more selector expressions or space-separated model names, matching dbt's syntax), `--full-refresh` and `--verify`. The target must be `dev`
  (or the `dbt_target` named in `.dex/config.yml`); production-looking targets
  are refused outright, before the cost gate, and `--confirm` cannot override
  the refusal. On a billed connector the cost gate is priced upfront: dex runs a
  free `dbt compile` and dry-runs each compiled node through the connector's own
  estimator (the same one `explore` uses), summing the result into the
  `needs_confirmation` estimate. Where the Elementary package is installed, that
  compile passes `edr_cli_run` and `disable_dbt_invocation_autoupload`, so it
  adds no row to the package's tables. With `guards.approved_functions`, a project
  whose own SQL or YAML reads one of the two is refused, since the build runs
  without them. The YAML files of a package are not read where
  `packages-install-path` is templated, as only dbt knows their directory.
  It is a partial floor when a cold dev target has
  not built a node's inputs yet, and degrades to no estimate (with a note) when
  dex cannot open its own connection; the ceiling and the server-side
  per-statement cap bind regardless. On BigQuery, an incremental node whose
  batch filter is bounded by a subquery (the usual watermark over
  `{{ this }}`) is an upper bound rather than a measurement: a dry run prunes
  partitions only on a constant bound, and the job prunes on the subquery's
  result when it runs. Its `per_table_bytes` line is kept, since it is still
  what the job can bill at most, and `data.upper_bounds` maps each such line to
  the column it bounds; a note, and the over-ceiling refusal, say how much of
  the estimate those lines are. Where the Elementary package runs work no
  compiled node shows (#1309), the estimate is a floor and says so, keyed off
  what the package does for the target and never off whether it is installed:
  `cost.unpriced` names the kinds by code on the ask, the over-ceiling refusal
  and the finished build (`elementary_hooks` where its `on-run-start` and
  `on-run-end` hooks run; `elementary_monitoring_tests` where the package is
  enabled and the build selects its anomaly, `schema_changes` and other tests
  that check it, each with the `days_back` window it reads; and
  `elementary_test_extras` where dbt picks Elementary's test materialization,
  which can count each selected test's failed rows and query a sample of them),
  `data.unpriced` holds the record (`work`, `hooks`, `monitoring_tests` with
  `days_back` and `days_back_source`, `monitoring_test_count`,
  `materialized_test_count`, `release`, `release_reason_code`), and one warning
  per kind says what was left out. On an Elementary release outside the range
  from the oldest release the fixture runs to the newest, or one that cannot
  be read (#1445), `release_reason_code`
  is `elementary_release_untested` or `elementary_release_unknown`, each kind
  is counted wherever it may run (hooks that would return early, the monitoring
  tests and the materialization's extras of a disabled package, and the
  package's own tests among the extras), a default `days_back` is `unknown`,
  and one more warning names the release and the newest tested.
  The build's own pricing names its gaps in the same list (#1099):
  `build_nodes` where a compiled node's dry run failed (the warning naming the
  nodes and calling the total a partial floor stays), and `verification` where
  a `--verify` phase could not be priced upfront. `cost.estimate_quality` follows
  the list: `exact` becomes `approximate` (an `unknown` stays `unknown`), a total
  of zero becomes `unknown`, and neither is ever `exact`. `data.unpriced` stays the Elementary record and is absent
  without the package.
  A project without the package gets no Elementary code, so a build that also
  priced every node and phase reports `cost.unpriced: null`. One
  that disables the package for the target gets no monitoring test or test
  extra, and its hooks are named only where they still run: dbt disables them
  with the package's models, and a release before 0.20.0 whose hooks stay
  declared runs them without checking. A free connector prices nothing and
  claims nothing. dbt runs with cwd pinned to the project dir
  (relative `profiles.yml` paths resolve there, never against the caller's
  shell). When
  `packages.yml` (or a `dependencies.yml` with packages) is declared and
  `dbt_packages/` is missing, `dbt deps` runs automatically first; `transform deps`
  is the explicit install/refresh. `--cold-deps` is the explicit proof that
  a repair survives a reinstall: packages install into an isolated copy, the build
  runs from it, and `data.cold_verification` lists what the installed tree held
  that the reinstall did not reproduce. `data.prerequisites` names each failed
  node's owner, plan relation, previous-run context and supported repairs. A missing dev DuckDB database is an
  actionable refusal when the project reads from sources (seed it first), and a
  warning otherwise. On failure the envelope's `errors[0]` carries the first
  real dbt message; the rest land in `warnings`, per-entry capped, deduplicated,
  with a pointer to the full log when anything was trimmed.

  Each node in `data.nodes` carries dbt's `unique_id` alongside a readable
  `name`. The two are distinct because a generic test's id ends in a content
  hash, so a name taken from the last segment reads as `3249b83c15`; a green
  build reporting seventeen warning tests has to be able to say which
  seventeen.
- **`transform build`'s `success` is dbt's exit code, and `data.outcome` is what
  the run established.** The two are not the same question and the gap between
  them is not small: a build whose `--select` matched no nodes at all exits zero,
  and so does a build of a model the change never touched. `success` keeps
  meaning exactly what it meant, because that is the right meaning for a command
  line and because consumers read it. `outcome` is `validated` only when every
  node the change required ran and passed against artifacts that still describe
  the tree; otherwise it is `empty_selection`, `unrelated`, `partial`, `skipped`,
  `indeterminate`, `stale`, `failed`, or `not_run`, each of which a caller acts on
  differently. `indeterminate` is a run where nothing failed and a node reported a
  status dex does not recognize (`partial success`, `no-op`): such a node is never
  counted as built and never read as a pass, and a required one is listed under
  `data.completion.deliverables.unrecognized`. `built_unverified` (#1230) is
  `validated` with part of a named change still open, each reason under
  `data.completion.unverified`: a rewrite applied uncompared while its baseline
  was ready, an undeclared population change apply did not accept, or a
  high-severity finding the plan introduced (or, with no baseline, one on a
  model it edited), or an unedited model below the plan's edits whose rows or
  keys moved with nothing recording that population (#1231), or, on a build
  through Dagster, a model Dagster's materializations and dbt's run results
  disagree about (`orchestration_disagrees`) or did not build
  (`orchestration_not_built`, #1726). It is set on
  `data.outcome` and `data.completion.outcome`;
  `data.evidence.outcome` keeps `validated`, since a host recomputes that one
  from the evidence alone. `data.evidence` is where the
  reasoning lives: the dbt invocation, per-node status, materialization, the
  warehouse's own id for the node's main statement (`provider_operation_id`,
  where the dbt adapter reports one) and
  relation, what the selection asked for against what it matched, the manifest
  and run-results digests, the relations the run's successful nodes generated
  (a skipped node's surviving relation is not one), and the principal errors. `data.completion` leads the payload with
  the bounded summary of all of it, because `data.nodes` grows with the project
  and a reader whose harness cuts the output after a few kilobytes otherwise sees
  successful staging models and nothing about the deliverable that was skipped.

  `coverage` needs to be told which change the build is for, through `--for-plan`
  (a stored plan id) or `--for-plan-file` (an exported plan document, which is
  what a build sandbox holds instead of a store). It reports the nodes the change
  required, which of them ran, and how each requirement was derived: a model edit
  requires its own node, a `schema.yml` the nodes it documents, and a semantic
  YAML the dbt model its semantic model sits on. An empty `--for-plan` or
  `--for-plan-file` is refused rather than read as absent. Without either flag
  there is no coverage and the key is absent rather than empty, because an empty coverage
  block reads as "nothing required was built", which is the opposite of "nobody
  asked what was required".

  `coverage.covered` means a requirement matched a node in run results, including
  failed and skipped nodes; `missing` means it matched none. `built` lists the
  requirements whose matched nodes all succeeded, and `not_built` lists the rest
  (including missing requirements). These two lists partition `required`.
  Older evidence documents without these fields still validate and expose them
  as `null` (unavailable), not as a measured empty list. Outcome precedence and
  artifact digests retain their existing meanings.

  Each prerequisite's `previous_run` reports its status in the last available
  build artifact from the same target and dbt runtime. Available evidence carries
  `status`, `invocation_id`, `generated_at`, `selection`, `target`, `runtime` and
  `run_results_sha256`. Unavailable evidence has `available: false` and a
  `reason_code`: `no_previous_build`, `unreadable_previous_build`,
  `incompatible_target`, `incompatible_runtime`, or `node_not_observed` (which
  retains the run context). Completion blockers carry `previous_status` too.
  This context never changes `plan_relation`: a different selection or source
  tree may have produced it, and an earlier failure is not proof of causality.
  Dex saves only statuses and run metadata in `dex_previous_build.json` beside
  the resolved artifacts before pricing clears run results. Confirmation retries
  reuse it; compile, seed, test and run results never replace it. Ordinary and
  cold builds keep separate histories. No extra baseline build or scan runs.

  `selection.complete` is `null` for any selector using dbt's graph operators or
  method selectors. dex does not evaluate dbt's selector language, and a second
  implementation of it would disagree with dbt's own.

  `stale` is worth reading twice. `stale_artifacts` is the obvious version, a
  manifest older than the model sources, and it is close to unreachable from a
  build that just ran, because a successful dbt build rewrites its own manifest.
  `plan_drift` is the reachable one: a file the plan wrote no longer holds what
  the plan wrote, so the run validated a tree the plan does not describe. It
  fires on builds that otherwise look perfect.
- **`transform build --no-install-deps` refuses a missing package instead of
  installing it.** The default is unchanged and still runs `dbt deps` post-gate,
  which is what an interactive user wants and what keeps a first build from
  failing on a step the agent has no verb for. In a sandbox with no network and a
  pinned dependency set the correct outcome is the opposite, and a dbt failure to
  reach a registry names nothing useful. The refusal (`reason: prerequisite`)
  names each declared-but-uninstalled package and its version, and it fires
  immediately after the dev-target check, before any subprocess and before the
  free `dbt compile` that prices the run, on the same argument the dev-target
  check already makes: work that cannot succeed should not be priced first. A
  declaration dex cannot check by name (a git URL names a repository, and dbt
  installs under the package's own name) is reported separately rather than named
  on a guess.
- **`transform build` rebuilds a seed whose CSV header or declared column types changed.** dbt loads a
  seed into the table it already built, so a header that gained or lost a
  column fails to load and every model reading the seed is skipped behind it,
  and one that reordered its columns loads each value under the wrong name
  (dbt-duckdb loads by position). On DuckDB, before the build, dex asks
  `dbt ls` which seeds the build selects (dex does not evaluate the selector,
  and a default selector in `selectors.yml` counts), compares each one's header
  with the columns of its table in the DuckDB file the dev target writes, and
  runs `dbt seed --full-refresh` for each seed that differs. The same holds
  for a seed whose declared `+column_types` no longer match the column types of
  its table (#1083): a reload keeps the types the table was first built with,
  so a type repair to the project's own input data would otherwise do nothing.
  Types compare through the connector's aliases, so an equivalent spelling
  (`int` for `INTEGER`) is not a change. Removing a previously applied type
  declaration also rebuilds the selected seed, restoring CSV inference. Dex
  remembers successful seed loads in `dex_seed_column_types.json` beside the
  runtime's artifacts before pricing or `dbt ls` can replace the manifest.
  Failed and unselected seeds do not update their entries; timestamps prevent
  an older artifact from replacing a newer load. Ordinary and cold builds share
  this record for their common dev seeds, independently of prerequisite history.
  It adds no scan. Without an available applied contract, use `--full-refresh`
  explicitly when removing a type declaration. `dbt ls` parses
  afresh for the target, so neither a cleaned target directory nor a manifest
  left by another target decides which table a seed loads into; it adds one dbt
  invocation to every DuckDB build whose dev database file already exists (a
  file that does not exist yet holds no seed table to compare).
  `data.full_refresh` names the rebuilt seeds (`seeds`, `success`) and a line
  in `warnings` says why; a refresh that fails stops the build, with
  `dbt seed --full-refresh failed: ...` as `errors[0]`. A dev target dex cannot
  read is named in `warnings` and the build runs as it did before the check
  existed. Billed connectors do not run the check: the refresh would spend
  warehouse time outside the spend the build settles.
- **`transform build --full-refresh` rebuilds an incremental model from
  scratch** (#1015). An incremental run only adds or merges rows, so once an
  incremental model's logic changes, the rows the old logic wrote stay in the
  dev relation until it is rebuilt. The flag passes dbt's own `--full-refresh`
  to `dbt build`, on the dev target only. It is for that case, not a routine
  build, since a full rebuild scans the model's whole history.

  The pricing compile runs with `--full-refresh` too, so `is_incremental()`
  renders false and each rebuilt incremental model is priced as the full
  `SELECT` that runs rather than as its batch. On BigQuery its line then has no
  watermark filter and is not an upper bound. A model whose own
  `full_refresh: false` makes dbt ignore the flag keeps its incremental branch
  and its watermark filter, so its line is still named under
  `data.upper_bounds`. A note in the estimate counts the incremental models and
  seeds priced as a full rebuild.

  `data.full_refresh` is `{requested: true, models, seeds, not_refreshed,
  success}`, read from the build's own artifacts. `models` are the selected
  incremental models and `seeds` the selected seeds. `not_refreshed` names any
  whose own `full_refresh: false` config makes dbt ignore the flag, so their
  rows are not read as rebuilt. Tables and views are rebuilt by every build and
  are not listed. Snapshots ignore the flag. `data.evidence.invocation.full_refresh`
  is `true`, and `false` on every other build. With no `--select`, a `warnings`
  line counts the incremental models and seeds the build selected, which is the
  whole project unless a default selector in `selectors.yml` narrows it. The
  DuckDB stale-seed refresh above does not run, since the build already
  rebuilds every seed it selects. A failed build keeps `dbt build failed` as
  its `errors[0]` prefix. `--verify` compares the rows of each model in
  `data.full_refresh.models` with its driving parent (#1020), and prices that
  parent's count in the same estimate. An incremental model this build did not
  rebuild, one in `not_refreshed` and a microbatch model, which rebuilds only
  from its `begin`, keep the row-population skip, named in `warnings`.
- **Every dbt invocation Dex runs on the project writes one artifact directory**
  (#862, #1014). Dex's pinned dbt and a project's own runtime (a CI image, a
  teammate's install, a benchmark grader) used to share `target/`. When their
  versions differ, the second can fail before it evaluates anything. One
  observed case: dbt 1.12 leaves `target/run/<project>/snapshots/<name>.sql` as
  a directory, and dbt 1.10 raises `IsADirectoryError` opening it as a file.

  The directory is resolved once per command, before any gate, from
  `transform.artifacts` in `.dex/config.yml` (or `artifacts=` on
  `DexEngine.build`). Every invocation receives it as `--target-path`: the
  build, the compile that prices it, the seed `dbt ls`, and the settlement read
  after a failed run.
  - `isolated`, the default, is `<target-path>/dex/<dbt-version>/`. The runtime
    key is the dbt-core version, so two Dex runs share partial-parse state while
    another runtime never sees it. Where the version cannot be read (the build
    falls back to a `dbt` on `PATH`), the key is `dbt-unknown`, which still
    isolates. The directory sits inside the project's target path, so git and
    Dex's own shadow copies ignore it as they ignore `target/`. `dbt clean`
    deletes it with the rest of the target path when `clean-targets` lists that
    path, as it does by default; the next build writes it afresh. The project's
    own `target/` is never written.
  - `shared` is the project's own target path, for tooling that must find the
    artifacts there. Before anything runs, Dex refuses (`reason: guard`) a
    directory that holds a snapshot path another runtime left as a directory,
    or a `manifest.json` written by a different dbt minor version. The refusal
    names both ways out: `dbt clean` with the runtime that wrote it, or unset
    the setting. Nothing is deleted.

  The target path resolves the way dbt resolves it: `DBT_ENGINE_TARGET_PATH`
  (dbt 1.12's spelling, read first), then `DBT_TARGET_PATH`, then `target-path`
  in `dbt_project.yml`, then `target`. A templated `target-path` cannot be
  rendered here and falls back to `target`; setting `DBT_TARGET_PATH` to the
  rendered path points readers and the `shared` policy at the directory dbt
  uses. `data.artifact_directory` is the label of the directory
  written, relative to the dbt project directory (the directory that
  holds `dbt_project.yml`), not to the repository root or the process
  working directory. `data.artifact_directory_relative_to` is
  `dbt_project` and names that base. When the artifacts sit outside
  the dbt project (for example a `DBT_TARGET_PATH` that is not under
  it), only the final directory name is published and
  `data.artifact_directory_relative_to` is `directory_name`, because
  the full path is withheld. A path such as
  `target/dex/dbt-1.12.5` is therefore
  `<dbt-project>/target/dex/dbt-1.12.5`, even when the project sits
  in a subdirectory of the repository and the command was run from
  the repository root.

  Readers do not know which tool wrote last. Every manifest, semantic-manifest
  and run-results reader (`maintain verify`, `--use-project`, local
  `explore semantic`, `transform ground`, the dev-target preflight) reads the
  newer of Dex's directory and the project's own. That is a Dex build right
  after it, and the user's own `dbt parse` after that. A build's own reads (its
  pricing pass, its `--verify` sweep) are the exception: they read the
  directory the build wrote, and only that invocation's run results, so a dbt
  process writing elsewhere meanwhile cannot hand the sweep another run's
  manifest or another run's passing tests.

  dbt's JSON log names the invocation on every line. A `run_results.json` that
  names a different invocation (an earlier run, another tool) has its nodes
  dropped, the build is reported as a failure that says so, and no evidence is
  built from it. A missing `run_results.json` is `not_run` in the evidence, and
  one that lists no nodes is `empty_selection`. `success` stays dbt's exit code,
  so it can be `true` for either of those: read `data.outcome`, never `success`
  alone, to learn whether the build established anything.
- `transform build --verify` also compares each built model's columns with its
  `schema.yml`, with the detector and the finding codes of `maintain verify`
  (`column_missing`, `column_undeclared`, `column_type_mismatch`), scoped by
  unique id so one version of a model does not answer for another. It reads
  metadata through the adapter the build holds: no statement, no estimate line, no
  second handshake. `data.verification.column_contract` holds `checked`,
  `no_declared_columns` and `unchecked` (`model`, `reason_code`: `not_built`,
  `no_relation`, `relation_not_found`, `metadata_unreadable`), and
  `suppressed.column_contract` gives the reason when nothing was compared. A
  metadata failure explains the gap and keeps the build's result; a cost refusal
  is raised as usual.
- `transform build --verify` runs the `maintain verify` sweep over the nodes
  this build touched and reports it under `data.verification`, in one envelope
  with the build result. Opt-in on every connector, free ones included.

  `data.verification.ran` is always present: a build that did not verify and a
  build that verified and found nothing are different answers, and only the
  second means the models are clean. When it ran, the payload adds `scope` (only
  models with status `success` in this invocation), `scope_not_built` (the other
  reported models), `findings` and `finding_count` in the shape `maintain
  verify` returns them, and `suppressed`, naming every finding class that did
  not run and why.

  **Model names.** A model is named the way dbt selects it, here and in `maintain
  verify`, in the build's `nodes`, and in the per-node estimate. A versioned
  model carries its version, `dim_customers.v2`, the latest one included, because
  two versions are two relations that share one `name` and either can fail, lose
  rows, or go missing on its own. The sweep's scope names the successful models
  from the exact nodes the build ran, so a build of `dim_customers.v2` never judges `dim_customers.v1`. As in
  dbt's `--select`, `maintain verify dim_customers` selects every version and
  `maintain verify dim_customers.v2` selects one; the file stem that builds a
  version (`dim_customers_v2`) selects that version too. A plan's deliverables
  name a version by its label, so a `--for-plan` build of `dim_customers.v2`
  never answers for `dim_customers.v1`, and with `--verify` the build holds the
  plan's versioned models to its own manifest under
  `data.verification.model_versions` (a record per version, default and
  consumer, each reaching `data.completion.obligations`; #859).

  **Findings never fail the build.** A build dbt completed is a build that
  completed; whether a `row_loss` should gate a pipeline is a caller's policy,
  so findings stay out of `errors` and never change the status. A pointer line
  in `warnings` names the count so a caller reading warnings alone still learns
  they are there. A build that failed partway still reports the build-status
  half, which is when "which node failed, and what did it take down with it" is
  worth most; row population and the declared facts are suppressed there,
  because a half-built dev target is a mix of this run's output and the last
  one's.

  **An intended expansion ranks low.** A `row_fanout` on a model whose grain
  this build proved, by its own passing `unique` or
  `unique_combination_of_columns` test or by the declared-fact count, is capped
  at `low`, with `data.grain_proven` and `data.severity_cap_applied:
  grain_proven` (#841). The finding stays listed, so a gate on `high` needs no
  allowlist for a model that fans out by design, and a later fan-out on a wrong
  key elsewhere still ranks on its counts.

  **Declared facts.** The sweep checks what each built model's declaration
  says (#496): `unit_out_of_range`, `date_format_mismatch` (#2052),
  `additivity_contradicted` and
  `population_contradicted`, exactly as `maintain verify` reports them, plus a
  declared grain no `unique` test in the build already checks (a composite
  grain always), reported as `grain_broken` with `source: declaration`. A
  single-column declared grain renders as a `unique` test, which the build
  itself runs, and `null_rule: never` renders as `not_null`, so neither is
  checked twice. A declared `population.parent` is held to the parent's keys
  (`parent_population_missing`, `parent_population_unexpected`, #857), and a
  declared `history` to the snapshot's versions (`temporal_*`, #1027, one record
  per contract under `data.verification.temporal_contracts`), and a time
  column's declared `freshness` to the warehouse's clock (`freshness_exceeded`,
  #1460, and a declared daily `deadline`, `deadline_missed`, #1486, one record
  per declared check under `data.verification.freshness`), and a declared
  `not_future` to the same clock (`future_values`, #2053, one record per column
  under `data.verification.not_future`). A
  built model that
  declares no parent is measured against the parent dex drafts for it (#1228):
  orphan keys, missing parents and rows whose child columns are all NULL or zero
  (a sign of no child, not proof), one record per drafted model under
  `data.verification.population_delta`, a `population_delta` finding and
  `completion.obligations.needs_decision` where the counts ask which rows belong.
  Only the plan's models with `--for-plan`, at most 25 without. Every class that
  did not run is named in `suppressed` (`grain`, `unit`, `additivity`,
  `population`, `parent_population`, `temporal`, `freshness`, `not_future`);
  `population_delta` never is,
  since each model it considered has its own record.

  **Join coverage.** Every equality join the built models write is measured as
  `maintain verify` measures it (#857), with one record per join under
  `data.verification.join_coverage` and per declared parent under
  `data.verification.parent_population`, and `join_contract` suppressed with
  its reason when it could not run (a failed build, no joins, no connection).

  `no_relation` is never reported from a build: dbt's run results are
  authoritative for the nodes it just ran, and a node it reports as `success`
  has a relation whether or not dex's source scope covers it.

  **Cost.** The row counts a verdict needs are priced during the build's own
  pricing pass, off the manifest the free `dbt compile` wrote, and folded into
  the same estimate under a `(row counts)` entry in the per-table breakdown, so
  one `--budget` covers both phases. The declared-fact statements are priced the
  same way under `(declared facts)`, and the join coverage statements under
  `(join overlap probes)`, each gated after the build as their own
  phase of the same reservation, never as a second budget. Only relations the warehouse keeps no row
  count for cost anything, which is any view, and a view is dbt's default
  materialization; a table's count is free metadata. On a connector with no
  cost gate every count is made exact instead, because doing so bills nothing.
  Where the counts cannot be priced upfront (a cold dev target has nothing to
  dry-run against yet) a note says so, and they are priced again after the
  build as a phase of it, drawn against the reservation the build is already
  holding rather than as a second command. A phase that does not fit returns
  `ok` with the counts priced in `data.offer`, never `needs_confirmation`: the
  build is finished and billed, and reporting otherwise would invite a caller
  to pay for it twice.

  **Read scope.** Every other command refuses the namespace dbt writes to as a
  source, so exploration can never mistake a built model for a source table.
  `--verify` also reads that namespace for the length of the command, because
  the relations dbt just wrote are its subject. It is held apart from the
  committed allowlist and bounded by its own rules:

  - It need not exist. dbt creates it on a first build, so before that build it
    reads as empty, and the build is priced on its sources as usual. A committed
    allowlist entry that names nothing is still refused.
  - It is listed after dbt has run, so a first build sees the relations it
    created, and a rebuild is judged on the row counts dbt just wrote rather
    than on the ones listed while pricing.
  - `--scope` narrows the sources and nothing else: it can neither name the dev
    namespace nor drop it from the build that is judging it.
  - An allowlist that already covers it (the whole dev database, or an empty
    allowlist) reads it once.

  The dev namespace shows in the envelope's `connection.target` while it is
  read, and nothing is written back to `.dex/config.yml`. A model or package
  that sets `+schema` builds into `<dev schema>_<name>` under dbt's default
  schema naming; the manifest's relations in such a namespace, in the dev
  namespace's own container, are this target's output, so `--verify` (and
  `maintain verify --target dev`) reads those namespaces too and says so in
  `notes` (#1155). Where the built relations still cannot be seen (a custom
  `generate_schema_name` that lands outside the dev namespace's naming), row
  population is suppressed with a reason that names the gap rather than
  comparing nothing and reporting clean.
- `semantic define` refuses names that already exist in the project (use
  `update`); `update` refuses names that do not (use `define`); `semantic plan`
  accepts a mix and classifies per name, reporting `defined`, `updated`,
  `unchanged`, and `removed` in the envelope. `updated` means the definition's
  parsed content actually differs from the project's; a definition re-stated identically in the
  file that already holds it is `unchanged`. The distinction matters because a
  whole-file payload restates every definition in the file, so without it a
  two-metric change reports thirty objects as updated and the real blast radius
  is invisible in the one place a reviewer checks it. Key order and formatting
  are not changes; list order is, and identical content written to a different
  file is a move, so both read as `updated`.
- **Two payload units.** `--edits-file` carries whole files. `--definitions-file`
  carries individual definitions:
  `{"definitions": [{"kind", "path", "content"}, ...]}`, `kind` being
  `semantic_model` or `metric`, `content` that definition's YAML body (a mapping,
  written without the leading `- `). The name is read from the content, so the
  two cannot disagree. `path` is optional for a name the project has,
  defaulting to the file that declares it. For a new name it defaults to the one
  file that declares every existing definition of that kind or, when none of
  that kind exists yet, the project's only semantic file, with a warning naming
  the file, and is required when there is no such file or more than one.
  dbt's latest YAML spec nests a definition in a model's own entry. A new one that
  goes there names that model in `model` beside its content and goes to the file
  holding the entry; a metric in the top-level `metrics:` is sent without `model`,
  and with one its update is refused as a move. A model that no file builds is
  refused, since dbt ignores its entry. A semantic model in an entry is the entry's
  semantic keys and those of its columns, replaced as a set; the entry's other keys
  are compared before and after and must not move. A removal is refused while metrics would be left under a
  model with no semantic model, which dbt ignores without a warning. Only files in
  a definition's own spelling are its defaults, and neither spelling is started in
  a file written wholly in the other, unless the model's entry is already there.
  No semantic model is derived for a model whose semantics the payload writes.
  An explicit path that would relocate an existing definition is refused, because
  writing it to a second file duplicates the name. The engine writes each
  definition in place and preserves every other byte, comments included, then
  re-parses the result and compares it against what was sent. A file whose
  layout it cannot span safely (a flow-style sequence, anchors or aliases,
  multiple documents, tab indentation) is refused with `--edits-file` named as
  the way to edit it. Anchors and aliases are read from the YAML parse, so
  `*emphasis*` in a comment or a description does not count as one, and a file
  that does not parse is refused saying so. A project file that does not parse
  hides the definitions it declares, so a refusal that would call a name absent
  names each file that could not be read and why instead of reporting it "not
  in the project". Classification is scoped to the definitions named, so a
  spliced file's other definitions are reported in no class at all. Names
  implicitly created by `create_metric: true` measures count as existing metrics
  everywhere. Beyond MetricFlow's schemas, the engine
  resolves every metric input (ratio and derived inputs must reference metrics,
  not measures) and then runs the emitted YAML through dbt's own parser against
  a throwaway copy of the project; a plan that fails parse is never stored.
  When dbt is unavailable (or the project has no time spine yet) the parse
  degrades to a warning; `--no-parse` skips it. A stored semantic plan is applied
  with `transform apply` like any other plan (no id applies the latest unapplied
  one).
- **Removing a definition** is an entry with `"op": "delete"`, which carries the
  `name` (there is no body to read one from) and no `content`. It is always
  declared: a definitions payload never removes a definition for having gone
  unmentioned, because an unmentioned definition is what the unit promises to
  leave alone. `semantic define` refuses a removal; `update` and `plan` accept
  one, and it is reported as a fourth class, `removed`. One payload names each
  definition once, so what it asks for cannot depend on the order it is read in.
  A removal the surviving project still reads is refused, naming the reader and
  its file: a metric whose input is a removed metric, or a measure of a removed
  semantic model (`create_metric` names included). The check is over the state
  the payload leaves behind, so adding those readers' own removals or updates to
  the same payload satisfies it, in any order; what a reference index cannot
  resolve statically (a `Metric()` call inside a filter string) is left to dbt's
  parser. A removal that would leave a file declaring no semantic model or metric
  is refused as well, pointing at `transform plan --edits-file`: emptying or
  deleting a file is a file-level act, and the semantic verbs delete no files.
  The file comes back without that one definition, as an ordinary content edit,
  so the plan store, the diffs, and `transform apply` see the unit they always
  have.
- `semantic ossie define|update|plan` is the corresponding native-file route.
  Its namespace guard is the semantic-model namespace across every configured
  document: `define` rejects existing names, `update` rejects missing names,
  and `plan` reports a mixed change under `defined` and `updated`. Each edit is
  a complete configured `.ossie.yaml`, `.ossie.yml`, or `.ossie.json` document,
  one semantic model flat at its root (the earlier wrapped `semantic_model` list
  is refused with the migration named);
  Dex overlays all edits in memory and validates the prospective configured set
  before storing anything. It writes the accepted content byte-for-byte, with
  no YAML/JSON reformatting, and never changes a configured document absent from
  the payload. File removal is not part of this command.
- `semantic slayer define|update|plan` is the same route for SLayer model files.
  Each edit is one whole model file keyed as `semantic.slayer.models` names it,
  relative to `semantic.slayer.base_dir`, and nothing else under the storage root
  is writable. The prospective set is validated with the pinned release's own
  `SlayerModel` (current format `version`, unique names, path agreeing with name
  and data source, joins resolving within the set onto columns both sides have)
  and, for an edited model, a `default_time_dimension` that names a column, no
  key the pinned release does not declare at its level (SLayer ignores one, so it
  would be written and do nothing), and saved-measure formulas that parse. Every
  refusal names the file, the element, and for an unknown key the pinned
  release. Apply writes the authored bytes, all files or none, and a file
  SLayer's own storage rewrote after planning is a conflict that says so.
- `semantic cube define|update|plan` is the same route for Cube model files.
  Each edit is one whole plain-YAML file keyed as `semantic.cube.files` names
  it, relative to the repository root. A path off that list, a JavaScript
  model, `globals.py`, `cube.py`/`cube.js`, a configured file that is
  compiled-only on disk, and authored content that is compiled-only (Jinja, or
  `extends`) are refused by name, a compiled-only one with the reason the
  catalog's `compiled_only` gives. The prospective set is validated with the
  reader's own port of Cube's model rules (structure, unique names across cubes
  and views, join targets and `{member}` references resolving, view
  `join_path`s following declared joins, one join between a pair of cubes),
  and a key Cube does not declare is refused in a file the plan writes rather
  than warned about. A summing or counting cube on the one side of a join with
  no `primary_key` is a `fan_out` warning. Each cube and view an edited file
  carries is reported `defined`, `updated` or `unchanged`. Apply writes the
  authored bytes, all files or none, and a file changed after planning is a
  conflict.
- `semantic databricks define|update|plan` is the same route for Databricks
  Metric View YAML files (#1258). Each edit is one whole view body keyed as
  `semantic.databricks.files` names it; a path off that list, a `.sql` file,
  another suffix and a stem another file names are refused by name, and a delete
  is refused. The prospective set is validated by dex's port of the Metric View
  YAML 1.1 rules, every error refusing it, and in a file the plan writes an
  unknown key (at any level, `rely` included) and `fields` beside `dimensions`
  refuse it too. Each view is reported `defined`, `updated` or `unchanged`,
  compared as YAML 1.2. Apply writes the authored bytes, all files or none, a
  file changed after planning is a conflict, and nothing is deployed.
- `semantic snowflake define|update|plan` is the same route for Snowflake
  Semantic View YAML files (#1292). Each edit is one whole file keyed as
  `semantic.snowflake.files` names it, its view named by its own `name`; a path
  off that list, a `.sql` file and another suffix are refused by name, and a
  delete is refused. The prospective set is validated by dex's port of
  Snowflake's specification and validation rules, every error refusing it, and
  in a file the plan writes an unknown key, `access_modifier` on a dimension and
  `unresolved_member` (a read qualified with its own table naming no member)
  refuse it too. Each logical table (`view.table`) and derived metric
  (`view.metric`) is reported `defined`, `updated` or `unchanged`, compared as
  YAML 1.2, and a change to a view's other parts only reports the view. Apply
  writes the authored bytes, all files or none, keeping each file's mode, a file
  changed after planning is a conflict, and nothing is deployed.


Skill-to-subcommand mapping: `explore` fronts `connect`/`explore`; `transform`
fronts `transform` and `semantic`; `maintain` fronts the whole
`maintain` group. Within `maintain`, `snapshot` manages the baseline, `check`
plus `schema`/`volume`/`grain`/`semantic` detect drift (read-only), and
`reconcile` is the only verb that emits diffs (applied through `transform
apply`). Detection is read-only on every connector, but read-only is not free:
`schema`, `volume`, and the reference half of `semantic` read metadata and run
immediately, while `grain` and the dimension-cardinality half of `semantic` scan
the warehouse and take the `--confirm --budget` handshake on billed connectors;
`check` runs the free axes first and returns one combined estimate for the
scanning axes.

That estimate arrives as an **offer on a complete answer**
([`cost-controls.md`](cost-controls.md)), not as a pending charge. `check` and
`semantic` finish their free axes on every call and return `ok`, with the price
of the scanning axes under `data.offer`, which carries `axes` naming what the
estimate would add. `data.axes_run` names what completed, and reading both is
how a caller tells "grain found nothing" from "grain did not run", which the
status used to imply.

**The Elementary package's relations are not the project's drift.** On a project
that runs the Elementary dbt package, every run appends to the package's history
tables, leaves some of them empty and some columns NULL, and an upgrade adds a
column, so against a baseline that pinned them `maintain check` used to report
`row_count_changed`, `no_rows`, `fully_null_column`, `key_lost_uniqueness` and
`column_added` on them beside the project's own findings (#1590). The schema,
volume and grain axes now leave them out (#1613), on `check` and on the focused
`schema`, `volume` and `grain`. They are recognised by the one shared recogniser
(`package_relations` in `explore/elementary.py`): the namespace signature
`explore map` uses (#1311), read over the warehouse's identifiers and the
baseline's, so a `__tmp_` table the package dropped since the snapshot is not
reported dropped. Where the newest manifest on disk is readable it can only
narrow that reading: a recognised relation the manifest says another package
(the project) builds, in a namespace it names, is the project's, and a relation
it does not name keeps the signature's reading, since the manifest is parsed for
dev and the baseline may be production's. They are taken out of both sides
before any axis plans, so nothing is described, scanned or priced on them, and
any finding still naming one is dropped, from the envelope and from the drift
report `reconcile` reads. `data.excluded` is the block `explore map` returns,
always present on these four commands (`count: 0` and `reason: null` when
nothing was left out), and a note names the namespaces and the way back. A
project relation in the package's schema that is named like none of its models
is still checked; a relation named in `<objects>` is checked whatever it is,
and a scoped call leaves nothing out; `--include-elementary` checks them with
the rest, so an upgrade's schema change stays reachable. The semantic axis
reads the project's definitions against the full warehouse, unchanged, and
`maintain semantic` carries no `excluded`. Whether the package is running is
`maintain incidents`'s to read: its `sources` entry, and the coverage timeline,
which shows a run with the hooks off as an unobserved interval.

**A baseline reports its own coverage, and the axes only compare what it
covers.** `maintain snapshot` pins the exploration cache, and a cache is thin
whenever `explore map` stopped at its rank cutoff: past 50 objects it profiles
the top 25 and enters the rest as metadata alone. An object the baseline holds no
columns for has an *unknown* column set, not an empty one, so the schema axis
compares no columns for it rather than reporting every live column as added, and
the grain axis has no keys to probe. Both `snapshot` and the detectors warn and
name the objects, and `snapshot` reports `column_detail_count` beside
`dataset_count`, so partial coverage is never mistaken for a clean bill. Run
`explore map --full` before snapshotting to cover everything. The detectors also
warn when the baseline was pinned from a cache older than
`profile_freshness_hours`, judged on the capture time recorded in the baseline
rather than on which file was written last, so re-pinning cannot silence it.

**A baseline does not pin a profile its relation has moved past, where it can tell.** The cache keeps
a profile until something profiles that relation again, and a `transform build`
that adds a column to a model does not, so pinning the cache as it was made the
next `maintain check` report the columns the plan shipped as `column_added`
([#1518](https://github.com/exmergo/dex/issues/1518)). Before pinning,
`maintain snapshot` also reads the warehouse's free listing of the scopes the
cache covers: a cached relation the listing does not hold is `relation_gone`,
left out of the baseline and named in a warning, so the next `maintain check`
does not report a table that was already gone as `table_dropped`
([#1661](https://github.com/exmergo/dex/issues/1661)). It compares each
remaining cached profile's columns (names, types,
nullability) with the relation's table metadata, the free read the schema axis
makes, and reads the dbt runs on disk and Dex's node record, each build counted against the
relation each run recorded (the manifest's only for the invocation that wrote
it; any other build is left out and counted under `builds.unattributed`). A
profile whose columns moved is `schema_changed`: it is
pinned from the metadata, which is what the schema and volume axes compare
against, without the keys and distinct counts that described the relation
before, so the grain and cardinality axes have no baseline for it until
`explore profile <relation> --refresh` and another snapshot; a join measured on
a column the relation no longer has, or on a relation left out of the baseline
altogether, leaves the baseline too. A profile older
than the relation's last successful build, with its columns unchanged, is
`rebuilt_after_profile`: pinned with its row and byte counts refreshed, and
reported, since its keys and distinct counts may describe the data before the
build. A profile whose columns still match, and which dbt did not rebuild, is
still pinned with the row and byte counts the metadata holds. Where an exact
row count differs from the profile's, or a catalog estimate is at least 10%
off, the relation is `row_count_moved`: listed and named in a warning, since
its keys and distinct counts may describe the earlier rows, and
`explore profile <relation> --refresh` is what gives those a new baseline.
A smaller estimate difference is pinned and not listed, the same fraction
`maintain check` uses before it reports a volume change. A byte-size change
alone is not listed. All four are listed under
`data.baseline.profile_check.stale` (25 at most, the rest counted in
`elided`) and named in a warning. A connection that cannot be
opened, a catalog whose read bills (Redshift Serverless, where pinning a cache
never woke the workgroup before), or a project with no manifest, leaves that half
`unchecked` with a `reason`, and a profile only that half would have caught is
pinned as it was: a snapshot that could not look never reads as one that found
nothing. A catalog that cannot be read at all leaves the `listing` half
`unchecked` too (`catalog_unreadable`) and keeps every entry: absence of
evidence never drops a baseline entry. Neither does a cached relation whose
own namespace lies outside the connection's committed scope: the listing never
looked for it, so it is kept, the same rule
[#984](https://github.com/exmergo/dex/issues/984)'s carry-forward follows. A
namespace the listing did not enumerate is kept for the same reason: coverage
asks what the listing read, not what the scope allowed it to read, so a schema
the listing's own schema list does not name was never enumerated. A cached name
that carries no namespace at all has nothing to place and is kept too.

**A cached relation `maintain check` does not list is not pinned**
([#2204](https://github.com/exmergo/dex/issues/2204)). The cache can hold a relation
the source allowlist does not reach: a dev build profiled with `--target dev`, or a
schema that has since left the allowlist. A whole snapshot leaves it, and any join
measured on it, out of the baseline, where it would be reported as `table_dropped`
on every check. The cache keeps it. `data.baseline.profile_check.scope` lists each
one under `left_out` (25 at most, the rest counted in `elided`) with `reason`
`outside_source_scope`, and a warning names them. `scope` is `unchecked`, and the
whole cache is pinned, where the catalog was not read (`connection_unavailable`,
`metadata_read_billed`), where `--scope`, `--project` or `--dataset` narrowed the
connection (`connection_narrowed`), and where the allowlist does not resolve
(`scope_unreadable`). `--finding` and `--relation` do not ask, and carry no `scope`.

**A changed declaration is drift, even with the SQL untouched.** A model's
declaration ([#491](https://github.com/exmergo/dex/issues/491)) records which
rows belong, what one row is and how each measure adds up, so changing it
changes what the model's numbers mean. `maintain snapshot` fingerprints it per
model and per column, one hash per field over a canonical form, so reflowing a
description or reordering a grain is not a change and no declared value lands
in `.dex/`. `maintain semantic` and `maintain check` report
`declaration_changed` (one field, with `data.change` of `changed`, `added` or
`removed`), `declaration_added` and `declaration_removed` on the semantic axis.
Changes to population, history, grain, additivity, unit, aggregation, range,
date_format, freshness, continuity, not_future, partitions or raw_log are
`high`; a description is `low`. The comparison reads the repository and the snapshot
only, so it is free on every connector. `data.declaration_drift.checked` says
whether it ran: a baseline pinned before declarations were fingerprinted, or a
project format that does not read them, is `false` with a `reason` and a
warning, never an empty, clean-looking result. `maintain snapshot
--project-only` baselines the declarations without re-measuring the warehouse.
A native semantic layer (Ossie, SLayer, Cube) is fingerprinted the same way,
from the `dex` block of each definition's `ai_context` or `meta` and of its
members', with its primary key as the grain, so a changed key is a `high` grain
change. Its findings carry `data.layer: semantic` and the vendor. With no
transformation project the status is the layer's own; beside one, the layer's
is under `data.declaration_drift.semantic_layer` and `checked` is true only
when both were compared.

**`explore semantic` queries the semantic layer; `transform` and the `semantic`
group author it, and `maintain semantic` detects drift in it.** Three backends
answer the same three subcommands through one abstraction, chosen ambiently by
`semantic.vendor` and `semantic.deployment` in `.dex/config.yml` (the released
`semantic.backend` spelling of the two is still accepted) and overridable per
command with `--local` / `--api`. Those two flags name **who executes**, not which
vendor: every catalog and every result reports it as `execution` (`dex` or
`vendor`), and that is the axis the guards read. A vendor-executed backend owns the
warehouse connection, so dex never holds a statement it could price or cap, and
every hosted result carries a warning saying exactly that.

**`vendor: ossie` reads native Apache Ossie documents from the repository**, with
no dbt project and no MetricFlow in the path. It is catalog-first because the
format is: Ossie specifies interchange metadata and not a portable query runtime,
so `list` answers and `query` and `values` refuse by name rather than inventing
filter grammar, join planning, and execution semantics the document's author never
stated. `--for-dimension` refuses too, off the backend's own declared
`unavailable` block rather than off a vendor name: Ossie states no
metric-to-dimension relationship, and answering "no metric can be grouped that
way" would be a claim about the layer where the truth is that this backend was
never told. The documents are named in `semantic.ossie.files`, including for an
Ossie-only repository. They are confined to the repository, and selecting Ossie
without the `[ossie]` extra refuses and names it. dex pins the Ossie schema by
content hash rather than by the version string the document carries, and records
that hash as the layer's `format_version` in a snapshot, so a moved pin is one
`semantic_format_changed` finding rather than a layer of changed definitions. Keys
and relationship columns name fields and reach the warehouse through each
field's expression. A dataset-scoped metric is listed as `dataset.metric`. See
`references/semantic-layer.md`, and `references/ossie-compatibility.md` for what
dex accepts, checks, links, and declines to claim under that pin.

**`vendor: slayer` reads SLayer model files from the repository**, the ones named
in `semantic.slayer.models` under `semantic.slayer.base_dir`, each validated by
SLayer's own `SlayerModel` from the release the `[slayer]` extra pins. A file in
any format version but that release's current one is refused before SLayer can
migrate it, and every refusal names the file and the element. `list` answers:
each model is a semantic model, each column a dimension keyed `model.column`, and
each saved measure a `formula` metric groupable by its own model's columns, so
`--for-dimension` answers too. Measures and entities are declared `unavailable`,
because a saved measure declares no aggregation and SLayer has no entities; its
keys and joins reach `explore` through the declaration channel instead. `query`
and `values` run locally with `execution: dex`: SLayer renders the SQL as a dry
run and dex executes it through the same PII gate, relation pre-check, cost
handshake and columnar cap as the local MetricFlow backend, so SLayer never opens
a datasource, never reads a credential, and never touches the warehouse. A query's
metrics are saved measures on one model, grouped by that model's own columns, with
`--where` in SLayer's own filter syntax; an ad-hoc formula is refused. DuckDB,
BigQuery, Snowflake, Postgres and Redshift are supported, and Databricks,
ClickHouse and Trino are refused with the reason. Values SLayer caches in a model file
(`sampled_values`) are never read. See `references/semantic-layer.md`.
`maintain` reads the same models on every axis without opening a SLayer
datasource or SLayer storage: the baseline records the SLayer release and model
format version, declared keys and join `cardinality` are measured on the grain
axis, and the schema axis runs SLayer's own `validate-models` comparison on the
metadata dex captured, whose removals `maintain reconcile` plans through the
`semantic slayer update` route.

**`vendor: cube` reads Cube model files from the repository**, the exact paths
named in `semantic.cube.files`, statically and with no Node runtime, no Cube
server and no warehouse connection. Each plain-YAML cube and view is validated by
dex's own port of Cube's model rules (`CubeValidator.ts`, pinned to one Cube
release), and every refusal names the file and the element. A `.js` file, a YAML
file carrying Jinja, and a cube or view using `extends` are compiled-only: named
in the catalog's `notes` and its `compiled_only` list (`file`, `reason`,
`element`), never translated. `list` answers. Each cube is a semantic model on
the relation its `sql_table` (or a plain single-table `sql`) names, and each view
a semantic model with no relation whose members keep the cube member they expose.
Each dimension is keyed `cube.member`. Each aggregating measure is a measure and
a `simple` (or, with `rolling_window`, `cumulative`) metric, and each calculated
measure is a `ratio` or `derived` metric over the measures it references. A
metric is groupable by its cube's dimensions and those its declared joins reach,
so `--for-dimension` answers. Entities are declared `unavailable`: `primary_key`
and joins reach `explore` through the declaration channel instead, at confidence
1.0. `query` and `values` are governed: Cube has no SQL renderer outside a Cube
server, so dex asks the server at `semantic.cube.url` to render over `/v1/sql`
(planning, never executing), holds every member the query names to the server's
`/v1/meta` first, refuses a plan from a pre-aggregation, of more than one
statement, or rendered for another warehouse, binds Cube's parameters as literals
of dex's dialect, and runs the statement through the governed spine in a UTC
session, `execution: dex` (see
[Querying: Cube renders, Dex executes](cube-compatibility.md#querying-cube-renders-dex-executes)). `maintain`
runs every axis on the layer without starting a Cube server: the baseline records
`vendor: cube` and each compiled-only definition by its content (a change is
`compiled_only_changed`, never compared structurally, and a warning says so on
every run), `primary_key`s and each join's `relationship` are measured on the
grain axis, categorical dimensions are re-counted on the semantic axis, and the
schema axis holds each member's columns and type to dex's own metadata, whose
removals `maintain reconcile` plans through the `semantic cube update` route. `semantic cube define|update|plan` authors the files, and a
declared dbt mart derives a cube of its own (see `transform plan` above). Selecting the vendor without the `[cube]` extra (the dialect
engine) refuses and names it. See `references/semantic-layer.md`.

**`vendor: databricks` reads Databricks Metric View files from the repository**,
the exact paths named in `semantic.databricks.files`, statically and with no
Databricks package and no workspace connection; dex never deploys a view. Each
file is one Metric View YAML body (the document `CREATE VIEW ... WITH METRICS
LANGUAGE YAML` holds), named after its stem; a `.sql` file is refused by name.
Each body is validated by dex's own port of the Metric View YAML 1.1 rules, with
YAML 1.2 booleans so a bare `on:` key stays text, a version other than `1.1`
refused by name, and every refusal naming the file and the element. `list`
answers. Each view is a semantic model on the relation its `source` names (or a
plain single-table projection query), each field a dimension keyed `view.field`,
each single-aggregate measure a measure and a `simple` metric, `MEASURE(a) /
MEASURE(b)` a `ratio` and any other composition `derived`, with the view's
`filter` on every metric. A metric is groupable by its own view's fields, so
`--for-dimension` answers. Entities and time grains are declared `unavailable`;
each join's key pairs and arity, and each `rely.at_most_one_match` key on the
joined table, reach `explore` through the declaration channel at confidence 1.0.
`query` and `values` run governed on the Databricks connector (#1362): dex
renders `SELECT ... MEASURE(<measure>) ... FROM <deployed view> GROUP BY ALL`
from the catalog, finds the deployed view by its file's stem with a
warehouse-free Unity Catalog listing, prices the statement from the base tables
the request reaches, and executes it through its own connector under
`STATEMENT_TIMEOUT`; `values` runs the PII gate first. Before anything is
priced, the deployed view is read back with Unity Catalog's `tables.get`
(`view_definition`, no warehouse) and everything the query relies on (the
`source`, the `filter`, each member and every member it reads, a grained field's
`format`, and the joins those reach) is held to the file; a difference, or a
deployment that cannot be read back, refuses (#1363). `list --deployed` reads
the views deployed from the files instead, with `source: deployed` and per-view
`coverage` (`full`, `limited`, `refused`); a plain `list` never contacts
Databricks.
`semantic databricks define|update|plan` authors the files through a stored plan,
never deploying them, and a declared dbt mart derives a view of its own (see
`transform plan` above).
`maintain snapshot` records `vendor: databricks`, `format_version: 1.1` and each
file's declared `version` (`definition_versions`, so a re-saved view is
`semantic_format_changed` for that file alone), and the layer-neutral axes read it: definition drift
on the semantic axis, each `rely` key and join arity on the grain axis. The
schema axis holds the views to the warehouse metadata with the four `declared_*`
codes, and `maintain reconcile` stores their removals as a `semantic databricks
update` plan (#1259). Selecting the vendor without the
`[metric-views]` extra (the dialect engine) refuses and names it. See
[Databricks Metric View compatibility](databricks-metric-views-compatibility.md).

**`vendor: snowflake` reads Snowflake Semantic View files from the repository**,
the exact paths named in `semantic.snowflake.files`, statically and with no
Snowflake package and no Snowflake connection; dex never deploys a view. Each file
is one Semantic View YAML document (what `SYSTEM$CREATE_SEMANTIC_VIEW_FROM_YAML`
takes and `SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW` returns), named by its own `name`
(a stem that disagrees warns); a `.sql` file and a legacy Cortex Analyst semantic
model are refused by name. Each document is validated by dex's own port of
Snowflake's specification and validation rules, qualified against `verify_only`
on a live account, with every refusal naming the file and the element. `list`
answers. Every name carries its view: each logical table is a semantic model
`view.table` on its `base_table` (or a plain single-table `definition` query),
each dimension, time dimension and fact a dimension row `view.table.member` (a
fact marked `kind: fact`, `groupable: false`), each single-aggregate table metric
a measure and a `simple` metric, one metric over another a `ratio`, and any other
composition (view-level metrics included) `derived`. A metric is groupable by its
table's dimensions and those its relationships reach many-to-one, so
`--for-dimension` answers. A single-column primary key is a primary entity and a
relationship referencing it a foreign declaration; every primary and unique key
and every key-equality relationship, with its arity, reach `explore` through the
declaration channel at confidence 1.0. `sample_values` are counted and never
surfaced. `query` and `values` are governed (#1290): Dex renders `SELECT * FROM
SEMANTIC_VIEW(<deployed view> DIMENSIONS ... METRICS ... [WHERE ...])` from the
catalog and runs it through the Snowflake connector under the cost guard, after
translation refusals, the PII gate, and a warehouse-free deployed-definition check that
locates the view with `SHOW SEMANTIC VIEWS` and refuses one whose read-back
(`SYSTEM$READ_YAML_FROM_SEMANTIC_VIEW`) differs from the repository on what the
query relies on; `list --deployed` reads the deployed views instead, with
per-view `coverage`. `maintain snapshot` records `vendor: snowflake` and dex's own rule-set
revision as `format_version` (the format has no `version` key), over a canonical
form, so a view read back from Snowflake fingerprints as its file; the
layer-neutral axes read it: definition drift on the semantic axis, each key and
relationship arity on the grain axis. `semantic snowflake define|update|plan`
authors the files through a stored plan, never deploying them, and a declared dbt
mart derives a logical table (see `transform plan` above). `maintain schema` holds
each view to the columns and types Dex captured, and `maintain reconcile` cuts the
removals out of the files as a `semantic snowflake update` plan (#1293). Selecting the vendor without the `[semantic-views]` extra (the
dialect engine) refuses and names it. See
[Snowflake Semantic View compatibility](snowflake-semantic-views-compatibility.md).

`list` costs no warehouse query on either backend, and neither does the reverse
lookup, which inverts the dimension list each metric already carries rather than
asking the layer a second question. `values` and `query` each execute one, and both
screen every dimension a request would touch before it is sent: on `query` a
flagged dimension is refused from the grouping or the filter, and on `values` it
refuses the command outright, since there is no aggregate to fall back to when the
whole output is values. Where only the name heuristic could screen a dimension, the
result says so, so weaker screening is never mistaken for evidence. The
field-by-field catalog contract, the two backends' declared asymmetries, and what
`dimension_scope` and `scoped_to` mean are in
[`semantic-layer.md`](semantic-layer.md).

`explore relationships` and `explore map` accept `--verify`, which measures each
inferred join with one aggregate overlap probe (non-null foreign keys, orphan
count) and adjusts its confidence; the result carries `verified` and
`orphan_fraction`.

When a dev or replica schema is in scope beside its sources (the connector's
configured dev namespace, or a schema that mirrors another's entities and
columns), inference finds every foreign key twice over: once inside each schema
and once across them. Both commands keep each foreign key's join to the parent
in its own schema and fold the same join to a parent of that entity in another
schema, along with every cross-schema join between two tables of one entity
(raw `customers` and the built `stg_customers` are copies, not a parent and its
child). A built
model's foreign key therefore keeps its join to the built parent beside it, which
is the one a declaration can `ref()`, and keeps a join to the raw table only when
nothing was built for that entity. The notes count what was folded.

Exploration starts bare: by default the warehouse is observed as-is, and a dbt
project in the repo earns only a discovery note. `explore profile`,
`explore relationships`, and `explore map` accept `--use-project`, which folds
the project's declared definitions into the result: `relationships` tests
become declared joins at confidence 1.0 (resolved against the connection's
inventory; a declared join that matches nothing or more than one object is
reported in `notes`, never guessed, and a declared edge wins over the same
inferred one), a semantic model's primary entity overrides the heuristic grain
(disagreements and contradicted `unique` tests land in `data_quality`), a
model's own declaration (#491) folds in as described below, and
models reachable from metric definitions rank higher alongside the configured
`ranking_hints`. The compiled manifest resolves names exactly when present;
an uncompiled project falls back to name-based resolution and says so. A
stale manifest (older than the model sources) is noted, not trusted silently.

**A model's declaration folds in on the same flag (#498).** Each profiled or
mapped object a declared model resolves to carries `declaration`: `model`,
`source` (`manifest` or `yaml`), `grain`, `grain_status`, `population` (`rule`
and `filters`, each `{column, includes, excludes}`), `columns` (each `{name,
role, unit, additivity, references}`), `elided_column_count`, and
`withheld_fields`. The key is absent rather than null where no declaration
resolved, so output without `--use-project` is unchanged.

- The declared grain is reported as `grain`, ahead of a semantic primary entity
  or a composite test, because it is the model's own statement of what one row
  is. `candidate_keys` stays measurement-only, and `grain_status` compares the
  two: `proven` (a measured key is exactly the declared grain), `contradicted`
  (a single declared column profiled with duplicates), `unmeasured`,
  `missing_columns` (the relation lacks a declared column, so the grain is not
  applied), or `unprofiled`. A data-quality note states where the grain came
  from whenever it differs from the measured one.
- A column's `references: <model>.<column>` becomes a declared join at
  confidence 1.0 with `declared_by: declaration <model>.<column>`. The #491
  writer renders a `relationships` test beside every `references`, so the usual
  case is one edge with both sources in `declaration_sources`; a test naming a
  different column for the same two relations is reported in `data.conflicts`.
- The declaration is read from the repository on every run and never written to
  the cache: a profile served from the cache is annotated as accurately as a
  fresh one, and a removed declaration clears on the next run. Over a stale
  manifest the YAML is read instead, since a declaration is plain YAML a human
  edits.
- A native semantic layer is a declaration source too, with no dbt project needed.
  Its `primary_key` is the declared grain at either arity, reported ahead of a
  measured key; an Ossie `unique_keys` entry, a SLayer `unique` flag and a dbt
  `unique` test are measured and never reported as the grain. Population, role,
  unit, additivity and `references` come from `dex` metadata (`ai_context.dex` on
  Ossie, `meta.dex` on SLayer and Cube), and a document annotated before these
  were stored reports no role until it is annotated again. The metadata is
  untrusted text: a part of the wrong shape, or outside the vocabulary, is left
  out and named in `notes`, and the note never repeats the value.
- Where a dbt model and a native layer declare one relation, the dbt declaration
  is reported whole, since a layer's is derived from it, and `notes` names both
  and any grain they disagree on.
- Declared columns are capped at 12 per object (`explore profile --columns all`
  lifts the cap there; `explore map` binds it in every mode), with the cut
  counted in `elided_column_count` and in `notes`.
- A population's values and its free-text rule are column values all the same:
  values-free mode withholds the rule and every filter value. In full mode,
  any filter on a PII-flagged column withholds the entire rule and that filter's
  values, at any confidence. The null fields are named in `withheld_fields`.

`explore relationships` and `explore map` also accept the independent
`--use-hosted-semantic-layer` opt-in. It permits a configured hosted layer read;
when that layer cannot expose physical relations (as dbt Cloud currently cannot),
dex reports the partial linkage and does not invent warehouse edges or exposure.

**The project's semantic layer folds in on the same flag**, in both directions,
and neither direction costs a warehouse query.

Every entity two semantic models share is a join the layer states outright, with
the physical key named per model, so those arrive as **declared** joins at
confidence 1.0 beside the `relationships` tests, through the same endpoint
resolution and the same never-guess rule. `declared_by` on the edge names the
entity, which is the part a reader can look up with `explore semantic list` and
the only part the edge does not already carry; a `relationships` test leaves it
unset, because it declares exactly the two columns the edge already names. An edge
both channels declare is counted once. `notes` says how many came from the layer
and, separately, how many of those name-based inference did not find, which is the
case that matters: the layer routinely joins columns that share no name.

In the other direction, each object in `data.objects` carries `semantic_models`,
the models that sit on that relation. Empty is an answer: a relation nothing in the
layer reads is a different object from one several metrics are built on, and row
counts and PII flags cannot tell them apart. Every object in view is rewritten
whenever the layer was read, so a model dropped from the layer clears rather than
leaving a stale claim. A project with no compiled semantic layer contributes
neither direction and is not an error on this path; `explore semantic list` is the
command whose subject is the layer, and it is the one that refuses by name.

**A key is ranked, and the reason travels with it.** `candidate_keys` is ordered,
tightest proven key first, so the first entry is the one `grain` elects and the
rest are alternatives rather than an unordered set a caller has to guess through.
`key_evidence` carries one entry per combination the profile considered, each with
its `columns`, a `status` of `reported` or `suppressed`, and a `reason` in the
profile's own words. The reported entries are in the same order as
`candidate_keys`, which is the invariant that keeps the two fields from drifting;
the suppressed ones follow.

Suppression exists because unique is not the same as identifying. Where one column
is unique on all but a handful of rows, every wider column in the table completes
it, and the resulting combinations are the same fact restated: the column has
duplicates. Reporting them as keys buries the real key among filler and puts a
test in scaffolded dbt on a tuple nobody meant. So they are suppressed from
`candidate_keys`, kept in `key_evidence` with the reason, and stated once in
`data_quality` alongside the counts. A caller learns from `key_evidence` that a
probe ran and found only artifacts; that a probe never ran, or was narrowed by the
budget, is what the probe's own notes say, and the two are not the same answer.

`key_evidence` is a `profile` field. `explore map` reports the best-ranked key as
`candidate_key` and is budgeted per object, so the full ranking belongs to the
command whose subject is one relation in full.

**`explore map` returns the map, not a receipt for it.** Alongside the counts,
`data.objects` carries each top-ranked object's row count, detected grain,
best-ranked candidate key (the full ranking and the reason behind each key are
`explore profile`'s `key_evidence`, which this payload deliberately does not
carry), notable columns (each with the role that earned it a place: `grain`,
`key`, `join`, or a PII flag) and data-quality findings, and `data.edges`
carries the join edges in exactly the shape `explore relationships` returns them.
It is budgeted the way `explore diagram` is budgeted: at most 25 objects kept by
rank, 12 columns per object, 40 edges, and 5 data-quality findings per object.
Every cap binds in every mode, `elided_object_count` / `elided_column_count` /
`elided_edge_count` report what each one cut, and `notes` names the count, the cap
and the way to read the rest, so a truncated answer never reads as a complete one.
`notes` is always present, so an empty list is the positive statement "nothing was
elided".

Which objects are eligible differs from `explore diagram` on purpose, and the two
commands share only the *column* selection. Every profiled object is eligible here,
including one that joins to nothing, because an isolated lookup table carrying PII
flags and an empty-table warning is exactly a finding; the diagram drops those,
since a box with no edge draws nothing. So a map can report more objects than the
diagram of the same cache draws, and the counts in the envelope always reconcile
with the objects printed beside them.

`--detail` widens what is *eligible*: every column rather than the notable ones,
and objects that were inventoried but never profiled. It lifts none of the caps.
It is deliberately not spelled `--full`, which on this command decides how much
gets scanned and therefore what the run costs; `--detail` decides only how much of
what was found comes back, and spends nothing.

**No column value crosses this envelope.** The cache holds `min_value`,
`max_value` and a value domain for the columns that earned them, and this command
does not read them: `explore profile` is where a caller asks for a value domain,
deliberately and one object at a time. PII is category and confidence, as
everywhere.

`explore map` never caps silently: past 50 objects it profiles the top
`profile_top_n` (default 25) by rank and announces the cutoff in `notes`
alongside `skipped_count` (`--full` profiles everything). `data.skipped` names
what it skipped: `count`, `by_namespace` (records of `namespace` and `count`,
largest first, each namespace being everything before an identifier's last dot),
and `objects` in rank order, highest first, each list capped at 25 with the rest
counted in `elided_namespaces` and `elided`. It is always present, so `count: 0`
on a `--full` run is the positive statement that nothing was skipped, and it
changes neither which objects are profiled nor the estimate.

**Elementary's tables are left out of ranking (#1311).** A project that installs
the `elementary-data/elementary` dbt package gets a schema of metadata tables
the package writes on every run (`dbt_run_results`, `data_monitoring_metrics`,
`elementary_test_results`), large enough to outrank the project's own tables on
size. `explore inventory --rank` and `explore map` recognise them from the
warehouse alone, by their signature: a namespace holding at least three of the
package's table names (its models at releases 0.15.2 to 0.26.1), one of them a
name only the package uses (`elementary_test_results`,
`data_monitoring_metrics`, `schema_columns_snapshot`, ...). In such a namespace,
each object named like one of the package's models, or like the
`<name>__tmp_<timestamp>` tables it leaves behind on BigQuery, is the package's;
nothing else in the namespace is, so a project that builds the package into its
own schema keeps its own tables ranked. The project's `+schema` is not read:
exploration starts bare, and a manifest parsed for the dev target names the dev
namespace, never the production one being explored. A recognised table is not
scored, not profiled by `map` (`--full` included), and not described in
`data.objects` or `data.top_objects`, even where an earlier `explore profile`
cached it; `map` keeps it in the cache as an inventory entry with no
`rank_score`. A profile an earlier `--include-elementary` run cached outside this
run's scope is carried forward as any out-of-scope profile is, recognised by the
same signature, and left out the same way, its rank cleared. `data.excluded` names them: `count`, `reason` (`elementary`, or
`null` when nothing was left out), `by_namespace`, and `objects` sorted by name,
each list capped at 25 with the rest counted in `elided_namespaces` and
`elided`. It is always present on `map` and on a ranked `inventory`, and apart
from `data.skipped`, which is the rank cutoff's. A note names the namespaces and
the way back. The tables stay readable: an unranked `explore inventory` lists
them, `explore profile` and `explore query` read them as any other, and
`--include-elementary` ranks them with the rest. `explore diagram` and
`explore relationships` apply the same rule (#1494), by the same signature.
The diagram reads it over the cache's identifiers, names only, so it stays free:
a cache an `--include-elementary` map filled with the package's profiles, or a
hand-run `explore profile` added one beside the inventory entries `map` keeps
for them, still draws none of them, `--full` included. A left-out object is never
counted as an elided entity; an edge onto one is dropped as any edge whose
endpoint is not drawn, counted in `elided_edge_count`, and connects nothing, so a
project table whose only join is onto one is isolated and drawn only with
`--full`. The signature has to be in the cache to read: a cache only
`explore relationships` has written holds no entry for the tables it left out (a
`map` keeps their inventory entries, and no later write drops them), so a lone
package table profiled by hand into it is below the signature and `--full` draws
it, with nothing excluded, until an `explore map` writes the rest.
Relationship inference leaves them out before anything is priced or profiled:
none is profiled, a metered connector's estimate prices none, and no join among
them (their shared `unique_id` columns) is inferred; a profile of one the cache
already holds is left as it is, read by nothing, and the joins among them an
earlier `--include-elementary` run cached are dropped from the cache, as on
`map`, where this run listed their namespace. Carried forward from outside a
narrower `--scope` instead, the tables are recognised among the carried profiles,
as `map` recognises them, and the joins stay in the cache and out of
`data.relationships`; `carried_relationship_count` counts only the carried joins
the list reports, so it agrees with `inferred_count`, which is derived from the
list. Only the package's own tables are left out, so a project
table sharing their schema is still drawn and profiled. Each command reports `data.excluded` in the shape `map`
does, always present, with a note naming the namespaces and `--include-elementary`
as the way back: on `diagram` it draws them, on `relationships` it profiles them
and infers joins among them. Objects skipped on a
re-map carry their prior profiles forward (`carried_forward_count`), each
stamped with its own `profiled_at`. A selected object whose cached profile is
still fresh (same connector, schema unchanged, profiled within
`profile_freshness_hours`, default 24; `0` disables reuse) is reused without a
re-scan and reported as `cache_hit_count`, so it never enters the cost preflight
or the billed handshake. `--refresh` forces a full re-profile of every selected
object even when the cache is fresh, for a source that changed in a way the free
metadata check cannot see. `explore relationships` and the standalone
`explore profile <objects>` reuse fresh profiles the same way
(`cache_hit_count`), so a `profile` on a table `map` just wrote is served free;
all three accept `--refresh`.

Global flags (shared resolution path): `--connector`, `--path` (DuckDB),
`--scope`, `--project` and `--dataset` (BigQuery only), `--repo-root`,
`--config-root`, `--confirm`, `--budget`, `--session-ceiling`,
`--no-session-ceiling`, and `--values-free`.

`--values-free` runs the command in values-free mode, where no value read from a
table appears in any result, refusal, error, note or warning: `explore profile`
withholds `min_value`, `max_value` and `value_domain`, `explore query` accepts only
aggregate-only statements, an error carries a code instead of a warehouse's words,
and a command not reviewed for the mode refuses. A host pins it for every command
with `DEX_RESULT_MODE=values_free` in the environment, and no flag turns it off;
`.dex/config.yml` never selects it. Every envelope the mode produces carries
`data.result_mode: "values_free"`. The rules, the command allowlist and the
residual risks are in [`values-free-mode.md`](values-free-mode.md).

`--session-ceiling <value>` and `--no-session-ceiling` are the two answers to the
one-time cumulative-ceiling ask below. Either one writes the answer into
`.dex/config.yml` and reports the amendment as an `update` diff; they are answers
to a question about the project, not per-command overrides, which is why they are
durable and why `--budget` is unaffected by both. The amendment edits the budget
lines in place and nothing else, so the file's comments, key order, and any key
this release does not read all survive it. Both answers are the person's; a
coding agent never supplies one on its own, and nothing it reads can.

A host caps the cumulative ceiling with `DEX_SESSION_CEILING_CAP=<magnitude>` in
the environment (or `DexEngine(session_ceiling_cap=...)` on the library). There
is no flag for it and `.dex/config.yml` never sets it. The ceiling in force is
the lower of the cap and `budget.session_ceiling`, and the cap alone where the
file sets none or recorded a decline, so neither answer above and no `dex config`
write can raise it; one that leaves the ceiling in force unchanged is still
written, with a warning naming the cap. A capped process is never asked the
one-time question, a refusal over the capped remainder names the cap as its
source, and a value that is not a positive number refuses every command
(`reason: configuration`). What it protects and what it does not:
[`cost-controls.md`](cost-controls.md#a-host-set-cap-on-the-daily-ceiling).

The `config` verbs take none of these. They read and write the committed file
before any engine is built, so a run override would be accepted and then do
nothing; each one is refused by name instead, pointing at `dex config set`.

`.dex/config.yml` is found by walking up from the `--repo-root` directory (default
the shell cwd) to the enclosing git root, the way git and dbt locate their project,
so a command run from a subdirectory resolves the project's config rather than the
current directory's. The walk anchors on the config file (a subdirectory holding
only a `.dex/` cache never shadows the real config higher up) and stops at the git
root (a stray `.dex/config.yml` above the repo cannot capture the session). The
`config` verbs find the file the same way, so they read and change the config the
next command will load. With no
config found anywhere and no explicit `--connector`/`--path`, the engine refuses
and names the fix rather than defaulting to DuckDB. A committed relative
`duckdb.path` resolves against the project root the config lives in, so the same
target opens from any subdirectory; a live `--path` stays relative to the shell cwd.
`dex demo`'s positional path differs because it names a file to write rather than
one to read: a relative one resolves against the `--repo-root` directory itself
(not the walked-up project root), so the demo writes exactly what
`cd <repo-root> && dex demo` would.

`--config-root <dir>` takes the configuration from `<dir>/.dex/config.yml`
instead, and nothing of the configuration is read from the project: a
`.dex/config.yml` there is not opened, so one that does not parse does not stop
the command. A relative `duckdb.path` in it resolves against `<dir>`, so two
checkouts read under one `--config-root` open the same file. `--repo-root` stays
the project: the dbt project, the `.dex/` cache and baselines are its own. A
`<dir>` without a `.dex/config.yml` is refused (`reason: configuration`) rather
than falling back to the project's. The flag reads a configuration and writes
none, so the commands that write the project's own `.dex/config.yml` refuse it:
`dex init`, `dex demo`, `transform init <name>`, every `dex config` verb,
and the `--session-ceiling` / `--no-session-ceiling` answers. The library's spelling is
`DexEngine.from_repo(repo_root, config=..., config_root=...)`
([Read two checkouts under one configuration](host-integration.md#read-two-checkouts-under-one-configuration)).

`--scope` is repeatable and narrows the source allowlist for one command. Each
connector reads it in its own namespace vocabulary: a `dataset` on BigQuery, a
`schema`, `database`, or `database.schema` on Snowflake, a `catalog` or
`catalog.schema` on Databricks, a `schema` on Postgres. It is never written back
to config, so `connect test --scope X` works before a connector block exists.

Two rules make it a cost control rather than a hint, both in
[`cost-controls.md`](cost-controls.md): it narrows and never widens, and it is
honored or named in an error, never dropped. `--project` and `--dataset` are
BigQuery vocabulary and error on any other connector; DuckDB has no namespace to
scope and refuses all three (its target is `--path`).

## Recognized raw logs

`explore inventory`, `explore profile` and `explore map` report a raw log that no
project declares (#2114). Dex looks for one layout, by its names:

- **The log** is a table whose columns are exactly `_dex_stream`, `_dex_key`, `_dex_op`,
  `_dex_payload`, `_dex_observed_at`, `_dex_run_id` and `_dex_seq`, in any case. One
  column more, one fewer or one renamed is another table, and so is a view.
- **Its ledger** is a schema or dataset that holds `requests`, `runs` and `streams`. It
  may sit apart from the logs: the `landing_table` of a stream says which log is its.

Dex reads the ledger and never the log. The layout may change, and a table that has it
today is not promised to be recognized by a later release. The declaration
(`meta.dex.raw_log`) is the stable way to say what a table is, and it always wins.

`raw_log` is absent on every other object. Its `status` says what it was read from:

| `status` | Read from |
|---|---|
| `declared`, `unreadable` | the project's declaration. For a table with this layout it is read without `--use-project` too |
| `recognized` | the column names and the ledger |

A recognized log whose ledger was read has `contract: known` and the fields a declared
one has, with `stream`, `kind` (`change` or `full_only`), `record_key` (the payload's
paths that form the key, empty where the key is a digest), `payload_format` (`json` or
`text`), `ledger` and `latest_complete_load`. In values-free mode `stream`, `record_key`
and the path in `order` are left out and named in `withheld_fields`.

Otherwise it has `contract: unknown`, the columns that play each part, and a
`reason_code`:

| `reason_code` | Meaning |
|---|---|
| `ledger_not_found` | no ledger in the scope this command reads |
| `stream_not_in_ledger` | no current stream names this table. One that spells another database names another table |
| `ledger_ambiguous` | two ledgers, or two current rows of one, name it |
| `ledger_too_large` | a ledger holds more than 10,000 streams, so none of its contracts is known to be the only one |
| `contract_unreadable` | the row holds a word or a name Dex does not accept. It is not quoted |
| `contract_version_unsupported` | the row was written under a version Dex does not know |
| `not_confirmed`, `budget_exhausted`, `probe_refused` | the ledger was not read: its price is under `data.offer`, the budget or a ceiling has no room for it, or the warehouse refused the statement |

What was read is kept in the `.dex/` cache for `transform plan --scaffold`, except the
age of a load. A relation one of the project's own models builds is never recognized,
where a parsed manifest names it.

## Baseline provenance

A baseline records what it was taken at, so a difference that comes from another
revision or another configuration can be told from drift (#2050). `maintain snapshot`
returns the record under `data.baseline`. `maintain check`, `schema`, `volume`, `grain`
and `semantic` return it held to the current state:

```json
{
  "revision": {
    "commit": "3f0137203f4c...", "uncommitted_changes": true,
    "uncommitted_file_count": 1, "uncommitted_files": ["models/stg_orders.sql"],
    "reason": null,
    "status": "different", "status_reason": null,
    "current": {"commit": "c3012b4d9a1e...", "uncommitted_changes": false,
                "uncommitted_file_count": 0, "uncommitted_files": [], "reason": null}
  },
  "configuration": {
    "digest": "sha256:9d1c...", "reason": null,
    "status": "different", "status_reason": null, "differs": ["warehouse"],
    "current": {"digest": "sha256:41aa...", "reason": null}
  }
}
```

| `status` | Meaning |
|---|---|
| `same` | Both sides are known and equal. For a revision, the same commit with no uncommitted project file on either side |
| `different` | Both sides are known and differ. A different configuration also adds a warning; a different commit never does, since committing the baseline makes a new one |
| `not_recorded` | The baseline was written before Dex recorded it. Never read it as a match |
| `unchecked` | One side is not known, and `status_reason` says why: one of the reasons below, `uncommitted_changes`, or `other_digest_version` (the baseline's digest covers another list of settings) |

**The revision** is the commit checked out where the project is.
`uncommitted_changes` says whether that commit does not hold the project as the baseline
fingerprinted it, and `uncommitted_files` names up to 25 of the files. Only files a
baseline fingerprints count: `dbt_project.yml`, `packages.yml`, `dependencies.yml`, the
SQL, YAML and CSV files in the dbt project's configured folders, the files a native
semantic layer lists, `dex_schedule.yml` and each `defs.yaml`. One counts when it
differs from the commit, staged or not, when it was deleted, and when `git` does not
track it, ignored files included. `profiles.yml` never counts, because it is often kept
out of `git` on purpose. The commit that stored `snapshot.json`, which
`maintain diagnose` reads, is a different and later one.

A field that cannot be read is `null` with a `reason`: `not_recorded`, `no_repo_root`,
`not_a_repository`, `no_commit`, `git_unavailable`, `no_project`,
`project_files_not_read` (a project format other than dbt, on a command that reads no
project layer), `project_files_unreadable`, `several_repositories` (the dbt project and
the other configured files are in different repositories, so one commit cannot stand for
both), `commit_changed` (another commit was checked out while the snapshot read the
project) or `partly_advanced` (`--finding` or `--relation` advanced part of the project,
so `commit` is the carried part's and may not hold the rest).

**The configuration** is a digest over two parts:

- **`warehouse`**: the connector; the target's path, project, location, account, host,
  port, database, workgroup, cluster, region and named connection, profile or service;
  MotherDuck's `read_from` and `mirror`; the source allowlist, MotherDuck's too where a
  local mirror serves the read; and
  `maintain.grain_min_rows`. `--scope`, `--dataset`, `--project` and `--path` count as
  what they put in force for the command.
- **`project`**: `project.format` and its options, `dbt_project_dir`, `semantic.vendor`
  and the settings that name its files, and, with orchestration on, the settings the
  schedule is derived from and `instance.url`.

The digest is over the settings as Dex reads them, so a comment, the order of keys or
the order of an allowlist does not change it. A DuckDB path inside the repository is
taken from its root, so two checkouts agree. Everything else is left out, including
budgets, prices, compute, user names, the dev and prod namespaces, PII overrides and the
profiling settings.

`maintain snapshot --project-only` keeps the warehouse part, which describes the side it
carries forward, and renews the project part and the revision. Over a baseline that
recorded no configuration, the digest is `null` with `carried_part_not_recorded`.

Two limits. Connection details found outside the configuration, such as `PGHOST`, are
not in the digest. And the digest is of the configuration when the snapshot was taken:
after changing the allowlist or the target, run `explore map` before `maintain snapshot`,
or the baseline pins tables mapped under the earlier one.

## Maintain finding codes

Use `code` to route built-in findings in `data.findings` and
`data.axes.<axis>.findings`. It identifies the kind of finding. Multiple
findings can share a code, and severity, measurements and wording can change.
Python hosts can iterate `exmergo_dex_core.maintain.drift_codes.DriftCode`
for each string value, category and description.

Dex adds codes only in minor releases and lists each addition in the
changelog. A code keeps its meaning. Renaming or removing one is a breaking
change. Dex announces the deprecation in the contract and changelog, keeps
emitting the old spelling for at least two full minor releases, and makes the
change only in a subsequent major release. Retired codes are never reused.

Keep and surface unknown codes for review. A newer engine or a third-party
semantic provider may supply codes outside the host's vocabulary. This table
covers built-in drift and verification findings, including those shared with
build verification. Build-only checks, incident causes and refusal reasons have
separate vocabularies, and so do [advisory proposals](#advisory-codes).

### Advancing part of a baseline

`maintain snapshot --finding <finding_id>` and `--relation <name>`, or
`DexEngine.snapshot(findings=[...], relations=[...])`, accept one repair without
accepting the rest of what drifted. A baseline is made of parts, and a part advances
whole:

| Part | What it holds | Selected by |
|---|---|---|
| `relation` | a warehouse relation's columns, counts and keys, and the joins that start from it | `--relation`, or a finding on it |
| `model` | a model's file and its declaration | a `model_*` or `declaration_*` finding |
| `definition` | one semantic definition and its declaration | a `definition_*`, `compiled_only_changed` or native `declaration_*` finding |
| `orchestration_definition` | one `defs.yaml` | an `orchestration_definition_changed` finding |
| `payload_path` | one path of a watched JSON column, with the paths its finding lists below it | a `payload_path_*` finding |

- **Everything else is carried forward unchanged**, and its findings stay in
  `.dex/drift.json`, measured against the new baseline. The accepted ones leave it.
- **Nothing is accepted unnamed.** With `--finding`, a part that also holds a finding
  you did not select is refused, naming each, and nothing is written. `--relation`
  accepts everything on the relation and lists it in `accepted_findings`.
- **`still_reported` lists the findings on an advanced part that the next check
  reports again**, with a `reason`:
  - `not_measured_against_baseline`: the finding compares the project or the data with
    a declaration (`dangling_reference`, `declared_grain_not_unique`,
    `fully_null_column`), so only a repair clears it.
  - `evidence_not_refreshed`: the newest profile of the relation still shows the old
    state. Keys and distinct counts come from a profile, and a snapshot scans nothing:
    run `explore profile <relation> --refresh`, and `explore relationships --verify`
    for a join, then advance again. Until then the baseline keeps the earlier key, so
    `maintain grain` still checks it.
  - `whole_layer`: the semantic layer changed vendor or format, so its definitions
    advance together, with `--project-only`.

  When no selected finding would clear, the command refuses and writes nothing.
- **A payload path is accepted as it was reported.** `--finding` pins it from the reading
  the finding was made on, so it scans nothing and the column's other findings stay
  outstanding. `--relation` reads the relation's watched columns again and accepts
  everything on them; where that scan is billed and not confirmed, their findings are
  `still_reported` as `evidence_not_refreshed` and the scan is under `data.offer`.
- **Each part has its own age.** `created_at` in the baseline is when the document was
  written. `warehouse_pinned_at` is when the part carried forward was pinned, and
  `advanced` maps each relation pinned since to when its columns and counts were read.
  `maintain diagnose` places a relation by its own time. `cache_updated_at`,
  `warehouse_from`, `tool_version` and the [`revision` and
  `configuration`](#baseline-provenance) describe the part carried forward. Where a
  project part advanced, `uncommitted_changes` is `null` with `partly_advanced`: no one
  commit is known to hold the whole project fingerprint.
- `--finding` needs a drift report measured against the current baseline. It cannot be
  combined with `--project-only`, and a baseline pinned on another connector is refused.
- It opens a connection to read table metadata, which is free except where reading the
  catalog wakes a billed Redshift Serverless workgroup, as `maintain schema` does.
- Two runs of `maintain snapshot` on one baseline are not serialized: a host that
  advances several findings runs them one after another.

### What reads a JSON path

`explore lineage --column <source>.<table>.<column> --json-paths`
(`DexEngine.lineage(column=, json_paths=True)`) returns `data.json_paths`:

| Field | Meaning |
|---|---|
| `paths` | Each path read, once, with its `readers`: `node`, `column`, `reads` and `presence_only` |
| `whole_readers` | What uses the document as a whole (a hash, a length, `DISTINCT`, a cast to a struct), and so depends on every path |
| `passed_on` | The outputs that hold the whole document under some name. Handing it on is no read, and what reads a path from one is listed under that path |
| `completeness`, `reason_codes` | `incomplete` where something may read the column and could not be followed, or the manifest is older than the project's files (`manifest_stale`) |
| `indeterminate` | What could not be followed: `node`, `column`, `reads`, `reason_code`, and in `json_path` the part of the path that is known |

- **A reader** is where the path is taken out of the document. A model that later selects
  the column it was put in reads that column, which `--column <model>.<column>` follows.
- **`reads`** is `value`; `rows` for a filter, a join or a grouping, with a `null`
  column; or `other` for an expression with no use found.
- **`presence_only`** marks a null test, a length or a type: it depends on the path being
  there and not on what is under it. A null or validity test of the whole document is
  no read of any path.
- **Paths** are spelled as `explore shape` spells them, whatever the dialect does. One
  element of a list and all of them are both `[]`. A key that reads as an identifier is
  `.*`, as `explore shape` withholds it.
- **A dot or a bracket** is a path only where the value is shown to be JSON. A struct's
  field is none.

Beside the codes of column lineage, a path has four: `json_path_not_literal` (built at
run time), `json_path_unsupported` (recursive descent, a filter, or a function that
searches at any depth), `json_function_unsupported` (a JSON function Dex does not
follow) and `json_text_rewritten` (read after the text was changed). The column is known
in each, so its edge stands.

### The shape of a JSON column

`maintain shape` (`DexEngine.shape_drift`) compares each JSON column the project declares
as a payload with the shape `maintain snapshot` pinned. A column is declared with
`meta.dex.payload` on the column of a source table or a model, or by a raw log's
`payload`. `data.shape_coverage` holds one record per declared column, on `maintain
shape`, on `maintain check` and `maintain snapshot` where one is declared:

| `status` | On | Meaning |
|---|---|---|
| `compared` | `shape`, `check` | Held to its pinned shape. `paths_unchecked` counts the paths a sample or the cap on paths could have hidden, `became_maps` names objects whose keys are no longer listed, and `limits_changed` says the declaration sets other limits than the shape was pinned with |
| `not_pinned` | all | No shape was ever pinned. Never read it as unchanged |
| `unchecked` | `shape`, `check` | A shape is pinned and was not compared; `reason_code` says why |
| `pinned` | `snapshot` | Read now |
| `carried_forward` | `snapshot` | Not read now, so the shape pinned at `pinned_at` stands |

`reason_code` is `not_confirmed`, `over_ceiling`, `budget_exhausted`,
`metadata_read_billed`, `invalid_declaration`, `relation_not_resolved`,
`column_not_found`, `column_not_text_or_json`, `columns_unreadable`,
`unsupported_on_connector`, `partition_filter_required`, `engine_version_unsupported`,
`depth_unsupported`, `query_refused`, `no_documents` or `connection_unavailable`. New ones can be added. `axes_run` names `shape` only where at
least one column was compared.

A finding names the relation, the column and `data.path`, spelled as `explore shape`
spells it, and is made at the outermost path that explains the change:
`data.paths_below` lists up to 50 paths that came or went with it and
`data.paths_below_count` counts them all. `types_before` and `types_after` map each JSON
type to its rows, `present_before` and `present_after` count the rows holding the path,
and `rows_before` and `rows_after` the rows that could: those where its parent is an
object, or an array for elements. `null` joining a path's types is no finding in
itself: `added_rows` below says when it has replaced another type.

`data.basis` says what the finding rests on:

- **`column`**: every row now, against every row then.
- **`added_rows`**: the pinned counts taken from the current ones. An append-only table
  keeps its old rows, so a field its source stopped sending never leaves the column, nor
  does a type it stopped sending there, and this is what shows either. `data.expected` is
  how many of the added rows would have held the path, or the types that stopped, at the
  earlier share. Once such a finding is accepted, each type is expected there as often
  as the rows added since the earlier pin held it: rows from before the change no longer
  count towards it, unless fewer than 10 rows were added or none of them held the type.
  These carry `exact: false`. A table not declared a raw log may have been
  rewritten instead, so there a shortfall also has to exceed what two samples would
  differ by.

| Code | Reported on `added_rows` where |
|---|---|
| `payload_path_dropped` | 10 or more were expected to hold the path and none does. It is the only finding of that path |
| `payload_path_retyped` | Some hold the path, and 10 or more were expected to hold one of its types and none does. `high` where they hold only `null` there, `medium` where they hold another type. `data.types_stopped` maps each type that stopped to the rows expected to hold it. Where presence fell as well, this is the one finding and its `detail` says both |
| `payload_path_presence_fell` | 50 or more were expected to hold the path and at most half do |
| `payload_path_added` | The path's stop was accepted, any of them holds it again, and none holds a non-null type there that the baseline did not. `low`, also where they hold only `null`. Where they bring a new non-null type, the finding is `payload_path_retyped` |

What the counts of added rows cannot say:

- **A sampled read turns the added-rows rule off.** Where the baseline or the current
  read was a sample (`scan.mode: sample`), none of these findings is made, and only
  `basis: column` is judged.
- **A whole snapshot starts the count of added rows again.** `maintain snapshot` pins the
  counts as they are now, so rows added before it, too few to be reported then, are not
  added to those after it. A stop the snapshot accepts, whole or with `--finding`, is
  not reported again as more rows arrive. A snapshot read as a sample keeps a stop
  already accepted, so the next full read does not report it again. A type that comes
  back after its stop was accepted is no finding.
- **A stop from before the first pin is reported as one since it.** The first baseline
  holds counts and no dates, so the finding comes once enough rows are added after the
  pin.
- **A type that stops partway through the added rows is not reported.** One added row that
  holds it is enough to say it still arrives: 40 rows with a number and then 2,000 with
  only `null`, all since the pin, give no finding. Pin again after rows known to be good,
  and the rows after that pin are judged on their own.

`data.readers` says which models read the path, from the SQL dbt compiled into the
manifest and with no query:

| Field | Meaning |
|---|---|
| `status` | `read`; `not_read`, said only where every model below the column was followed; or `not_determined` |
| `complete` | Whether that is all of them. `read` with `false` means there may be more |
| `reason_codes` | Why it is not complete: a code of [column lineage](#what-reads-a-json-path), `manifest_stale` (project files are newer than the manifest), `no_manifest`, `relation_not_in_project` or `lineage_unavailable` |
| `count`, `model_count`, `items` | How many readers, in how many models, and up to 20 of them: `model`, `column` (`null` for a filter or a join), the `path` it reads, `reads` and `presence_only` |
| `passed_on` | The outputs that hold the whole document. Handing it on is no read |

A reader of a path below the finding's counts, and so does one of a path that holds it.
A finding whose path is `not_read` is `low`, and any other keeps the rating of its code.
The readers are no part of `finding_id`. `impacted_models` is what it is on every axis:
the models below the relation, whatever they read of it.

Keys of an object used as a map are never compared; the types of its values are. A map
under the cap keyed by plain words reads as an object (see
[what `shape` returns](values-free-mode.md#what-shape-returns)), so a new key is a new
path, and its keys are in the baseline: lower `map_keys` for such a column.

### Finding identity

Every finding in `data.findings` and `data.axes.<axis>.findings`, and every one
`maintain verify` and `transform build --verify` report, carries a `finding_id`.
Use it to recognise a finding already reported, to date when it was first seen,
and to close its record when a run that checked the same scope and axes no longer
returns it. On a billed connector an unconfirmed `maintain check` leaves the
scanning axes out, so their findings are absent from it, not gone.

- It stays the same while the divergence lasts, on the CLI and in Python, in and
  out of values-free mode, whatever happens to the finding's size, severity or
  wording. A column retyped twice, or a definition edited twice, against one
  baseline is one finding: compare `data` to notice the second move.
- No two findings in one report share one.
- It is computed from the finding's `axis`, its `code` and the fields in the
  table's Identity column, never from `detail`, `severity` or a measurement. A
  finding whose code changes is therefore another finding: a column going from
  `mostly_null_column` to `fully_null_column` closes one and opens the other.
- It identifies a finding within one project, connector and target. A host that
  watches several keeps them apart itself.

In the Identity column, a list of names is compared without regard to order, and:

| Field | What it reads |
|---|---|
| `key` | `data.columns`, or `column` for a key of one column |
| `join` | both relations and every column pair of the join |
| `join_input` | the filters and grouping in `data.effective_input` |
| `element` | `data.element`, without a trailing list position |

`finding_id` is an opaque string: compare it, do not parse it. What it is computed
from is as stable as the codes are, and changing it for a published code is a
breaking change under the rule above. A code outside the table is identified by
`identifier` and `column`. Two such findings that agree on both are numbered in
the order they were detected (`-2`, `-3`), which keeps them apart in one report
only: when the first is repaired, the next takes its number. A semantic provider
whose findings have to be followed across runs sets `finding_id` on them itself.

### Acknowledged findings

Some findings are correct and intended: a join to an exception list that matches
few rows, a column that is NULL on most rows by design. `maintain.acknowledged_findings`
in `.dex/config.yml` records that a person accepts one, and why (#646):

```yaml
maintain:
  acknowledged_tolerance: 0.05   # the default
  acknowledged_findings:
    - finding_id: 5a0c39d0c3b1a7de42f6b8e19c7d2a10
      code: join_zero_overlap
      identifier: int_release_candidates__enriched
      reason: Exception seed; most releases have no exception.
      measured: 0.92
      tolerance: 0.02            # optional, for this entry only
```

| Key | What it is |
|---|---|
| `finding_id` | the finding, and the only key matched |
| `code`, `identifier` | the finding's own, so the entry reads in a diff. Where they differ from the finding `finding_id` names, the entry is not applied |
| `reason` | why the finding is intended, required |
| `measured` | the finding's share when it was accepted, as a fraction, copied from its `data` |
| `tolerance` | how far the share may move, either way, before the finding returns; `maintain.acknowledged_tolerance` where absent, five points by default |

Only a finding with a share can be acknowledged, because the share is what brings it
back:

| Code | `measured` is its |
|---|---|
| `join_zero_overlap`, `join_orphans`, `declared_join_orphans` | `data.orphan_fraction` |
| `mostly_null_column` | `data.null_fraction` |
| `row_loss`, `row_fanout` | `data.change_fraction`, compared by size |

An entry with any other code is refused as an invalid configuration, naming the
remedy: `maintain snapshot` for a change since the baseline, the declaration for a
finding that contradicts one, a repair for the rest.

`dex config set maintain.acknowledged_findings '<list>'` sets the list whole, existing
entries included. It answers with the diff and writes only on `--confirm`. That
confirmation is a person's decision, never an agent's.

`maintain check`, `schema`, `volume`, `grain`, `semantic`, `maintain verify` and
`transform build --verify` all report it the same way:

- **`data.acknowledged`** holds each acknowledged finding with an `acknowledgement`
  (`reason`, `measured`, `tolerance`). It is no longer in `data.findings`, in
  `data.axes.<axis>.findings` or in any count or severity. The list is always present.
- **`data.acknowledgements_not_applied`**, present where it is not empty, holds each
  entry that names a finding of this report and does not cover it. The finding stays in
  `data.findings` and a warning says why. `reason_code` is `moved` (with `current`, the
  share now), `label_mismatch`, `declared_required` (the model declares that every row
  of the join matches, so the declaration is what to change) or `not_measured`.
- A join's `data.join_coverage` record has the status `acknowledged`, with its counts,
  and a record with a finding carries that finding's `finding_id`.
- A full run that judged the entry's relation and no longer reports the finding says so
  in `notes`, so the entry can be removed. A run on named objects, or one that offered
  or suppressed the check, does not.

On a build, an acknowledged finding is not `introduced` and does not make `outcome`
read `built_unverified`. A finding that a plan moves past its tolerance is `introduced`
again where the last `--verify` build held it as acknowledged.

Three limits:

- A finding whose code changes is another finding. A join that goes from few matches to
  none (`join_no_match`) or a column that becomes NULL throughout (`fully_null_column`)
  is always reported.
- `mostly_null_column` begins at 95%, so five points never bring it back before it is
  `fully_null_column`. Give that entry a smaller `tolerance`, such as `0.01`.
- `maintain check` and `maintain verify` can both report one sparse join, under
  different codes. Each finding has its own entry.

`.dex/drift.json` keeps acknowledged findings, so removing an entry takes effect on the
next command. `maintain reconcile` proposes nothing for them unless `--finding` names
one. `explore profile` describes the data rather than judging it, and is not affected.

### Reconciling selected findings

`maintain reconcile --finding <finding_id>` and `--relation <name>` plan part of
the drift report, so one plan can be one reviewable change:

```bash
dex maintain reconcile --finding 5a0c39d0c3b1a7de42f6b8e19c7d2a10
dex maintain reconcile schema --relation raw.orders --relation raw.customers
```

Both repeat or take a comma-separated list, a finding named by either is
selected, and a drift class narrows both. In Python the same selection is
`DexEngine.reconcile(drift_class, findings=[...], relations=[...])`, with the same
`data`. Every name has to match: one that matches no finding, an empty selection,
or a finding of another class than the one given is refused with
`reason: request`, naming it, and nothing is planned. The drift report is read and
never changed, so the findings left out are still there for the next call.

`data.answers` is on every result that stored a plan, selected or not: one entry
per plan, with its `plan_id`, `paths` and `finding_ids`. A finding is listed when
the plan holds an edit it calls for. That includes the `unique` test proposed for
a lost key, which makes the break visible and does not repair it: read `kind` on
the proposal. A selected finding in no entry got an advisory proposal, or none.

`data.selection` says what the plans mean for the findings that were not selected:

| Field | What it holds |
|---|---|
| `finding_ids` | the selected findings |
| `left_out` | how many findings of the report were not selected |
| `also_answered` | findings outside the selection that a plan here answers too, because they need the same edit; `data.answers` lists them as well |
| `shared_files` | each file a plan writes that findings outside the selection still need edited, with that `plan_id` and those `finding_ids` |

Plans that write no file in common apply in any order. A plan is pinned to each
file as it was, so where `shared_files` is not empty, apply this plan first and
then reconcile the findings it names: a plan for them made earlier conflicts.
Two drifted columns of one table share its model file, and two tables documented
in one YAML file share that file.

Some edits cannot be made for one finding alone, and their other findings are in
`also_answered`. A native semantic layer (SLayer, Cube, Databricks, Snowflake) has
one removal computed for a whole model, and the schedule is derived as a whole, so
a plan for one stale entry re-derives every stale entry.

### Confirming a rename

A column that was dropped while another of the same type was added is reported as
`possible_rename`. Only a person knows whether it was one. Confirm it and reconcile
plans the rename instead of the drop and the add:

```bash
dex maintain reconcile --rename raw.orders.state=status
```

The value is `<relation>.<old column>=<new column>`, repeatable or comma-separated,
and `DexEngine.reconcile(renames=[...])` in Python with the same `data`. The new
column is always named, so a finding with several `candidates` is settled by the one
you name. `--rename` answers a finding and does not narrow the plan: the rest of the
report is planned with it, in one edit per file. With `--finding` or `--relation`,
the confirmed rename and its two halves join the selection.

The confirmation is held to the stored drift report. It is refused with
`reason: request`, and nothing is stored, when the report was measured against
another baseline, holds no such `possible_rename`, or does not list the new column as
a candidate. Reconcile opens no connection, so run `maintain check` first where the
warehouse may have changed since.

The plan renames the column in the source's YAML, in every model reading that source
and in what reads those: models, YAML columns and tests, unit test rows, `meta.dex`
declarations and dbt semantic models. A model that gives the column another name
(`state as order_state`) keeps it, and nothing below that model changes. A semantic
dimension, entity or measure named after the column keeps its name and gets an
`expr`. Warnings name each final model whose output column changes name, and each
incremental model or snapshot whose built table keeps the old column until it is
rebuilt.

A plan holds the whole rename or none of it. Where Dex cannot write all of it, the proposal is advisory
with `reason_code: rename_not_placed` and the reason in `action`, and neither half is
planned as a drop or an add. That happens where a model joins another input that has,
or may have, a column of the old name, or uses it in `USING`, where the new name is
already taken, where a source does not say which database and schema it is in, where a
`config()`, a macro argument or a computed semantic expression names the column as
text, where a Python model or an installed package's model reads it, and in a native
semantic layer.

### Advisory codes

An `advisory` proposal says why it holds no edit: `reason_code` is the reason, and
`needs` is what it waits for. Both are `null` on a `mechanical` proposal.

- `decision`: a person has to settle something first. Dex has no edit until then.
- `edit`: Dex could not place or write the edit. Someone else has to make it, or
  remove what stopped Dex.
- `nothing`: no edit is owed. The project already reflects the drift, or another plan
  in the result holds the edit.

A lost key can be backed by a `unique` test and still be advisory: the duplicates are
the decision. Python hosts can iterate
`exmergo_dex_core.maintain.advisory_codes.AdvisoryCode`. The codes follow the
stability rule of the finding codes above: they grow by addition in minor releases,
so route an unknown code by `needs`. `needs` has the three values here and keeps them.

<!-- advisory-codes:begin -->

| `needs` | `reason_code` | Meaning |
|---|---|---|
| `decision` | `rename_unconfirmed` | A dropped column may have been renamed. Confirm it with `--rename`, or treat it as a drop and an add. |
| `decision` | `renamed_column_not_read` | The rename is confirmed, and the project names neither the old column nor the new one. Decide whether it should read it. |
| `decision` | `relation_unmodeled` | A new relation appeared. Decide whether it enters the project. |
| `decision` | `relation_gone` | A relation the project or its semantic layer reads is gone. Repoint or retire what reads it. |
| `decision` | `orphan_unconfirmed` | Nothing declares the relation any more. Confirm nothing reads it before dropping it. |
| `decision` | `volume_unexplained` | The row count moved. Decide whether the new volume is expected. |
| `decision` | `cardinality_unexplained` | A dimension's distinct count moved. Decide whether its population changed. |
| `decision` | `grain_undecided` | A key repeats. Deduplicate, or change the declared grain or key. |
| `decision` | `join_undecided` | A join does not hold as declared or as measured. Decide which side is wrong. |
| `decision` | `semantic_reference_undecided` | A semantic definition reads something that is gone. Decide what it should read. |
| `decision` | `semantic_type_undecided` | A semantic declaration and the warehouse disagree on a type. Decide which is intended. |
| `decision` | `declaration_unconfirmed` | A declared rule changed since the baseline. Confirm it or revert it. |
| `decision` | `baseline_not_comparable` | The semantic layer cannot be compared with the baseline. Review the change before accepting a new baseline. |
| `decision` | `column_read_by_logic` | The staging model's own logic depends on the column or the row grain. Decide what that logic becomes. |
| `decision` | `payload_path_undecided` | The shape of a watched JSON column moved. Decide what the models that read the path become. |
| `decision` | `schedule_undecided` | An orchestration definition was changed by a person. Keep it or hand it back to Dex. |
| `decision` | `deadline_undecided` | Moving the trigger cannot meet the deadline. Revisit the deadline or the run. |
| `decision` | `finding_unreviewed` | Dex has no specific repair for this finding. Review it. |
| `edit` | `type_not_canonical` | A column changed type. The baseline holds the connector's spelling of a type, not a canonical one, so the finding does not determine the edit. |
| `edit` | `project_not_editable` | There is no project here that Dex can edit. |
| `edit` | `model_not_found` | Dex found no staging model it can edit for the relation. |
| `edit` | `model_not_placed` | The project format keeps its staging model where Dex cannot author one. |
| `edit` | `declaration_not_placed` | Dex could not place the change in the YAML that declares the model. |
| `edit` | `rewrite_refused` | Dex could not rewrite the model's SQL or YAML without guessing. |
| `edit` | `rename_not_placed` | The rename is confirmed, and Dex could not write every edit it needs, so it wrote none. |
| `edit` | `semantic_edit_not_placed` | Dex could not write the change into the native semantic layer's file. |
| `edit` | `semantic_plan_refused` | The native semantic layer's own validation refused the edit. |
| `edit` | `schedule_not_derived` | The schedule change was not planned. The result's warnings say why. |
| `edit` | `report_outdated` | The file changed after the drift report. Run the check again. |
| `edit` | `finding_fields_withheld` | Values-free mode left out fields the edit is built from. |
| `edit` | `measurement_missing` | The finding rests on a measurement that has not been made. |
| `nothing` | `already_reflected` | The project already reflects the drift. Accept it into the baseline. |
| `nothing` | `covered_by_plan` | Another plan in the same result holds the edit; `plan_id` names it. |
| `decision` | `unspecified` | A third-party provider proposed this and gave no code. |

<!-- advisory-codes:end -->

### The codes

<!-- drift-codes:begin -->

| Category | Code | Meaning | Identity |
|---|---|---|---|
| Schema and volume | `table_added` | A warehouse relation appeared. | `identifier` |
| Schema and volume | `table_dropped` | A baseline relation disappeared. | `identifier` |
| Schema and volume | `orphan_relation` | A previously built relation remains without a backing model or source. | `identifier` |
| Schema and volume | `column_added` | A relation gained a column. | `identifier`, `column` |
| Schema and volume | `column_dropped` | A relation lost a column. | `identifier`, `column` |
| Schema and volume | `possible_rename` | A dropped column has a plausible replacement. | `identifier`, `data.renamed_from` |
| Schema and volume | `column_retyped` | A column's reported type changed. | `identifier`, `column` |
| Schema and volume | `payload_path_added` | A path appeared in a watched JSON column, or came back after its stop was accepted. | `identifier`, `column`, `data.path` |
| Schema and volume | `payload_path_dropped` | A path of a watched JSON column is gone, or none of the rows added since the baseline hold it. | `identifier`, `column`, `data.path` |
| Schema and volume | `payload_path_retyped` | The JSON types at a path of a watched column changed, or none of the rows added since the baseline hold one of them. | `identifier`, `column`, `data.path` |
| Schema and volume | `payload_path_presence_fell` | A path of a watched JSON column is held by half the rows expected, or fewer. | `identifier`, `column`, `data.path` |
| Schema and volume | `nullability_changed` | A column's nullability changed. | `identifier`, `column` |
| Schema and volume | `dangling_source` | A dbt source no longer resolves in the warehouse. | `identifier` |
| Schema and volume | `model_added` | A dbt model appeared. | `identifier` |
| Schema and volume | `model_removed` | A dbt model disappeared. | `identifier` |
| Schema and volume | `model_changed` | A model's fingerprint changed. | `identifier` |
| Schema and volume | `row_count_changed` | A relation's row count crossed a drift threshold. | `identifier` |
| Schema and volume | `declared_column_missing` | A native semantic declaration names a missing column. | `data.semantic_model`, `data.declared_column`, `data.declared_member`, `element`, `data.key_columns` |
| Schema and volume | `declared_dependency_dropped` | A dependency of a native declaration disappeared. | `data.semantic_model`, `identifier` |
| Schema and volume | `declared_relation_missing` | A native semantic declaration names a missing relation. | `data.semantic_model`, `element` |
| Schema and volume | `declared_type_conflict` | A native declaration and warehouse column have incompatible types. | `data.semantic_model`, `data.declared_column`, `data.declared_member`, `element` |
| Grain and completeness | `key_lost_uniqueness` | A previously unique key now has duplicates. | `identifier`, `key` |
| Grain and completeness | `declared_grain_not_unique` | Rows repeat at the declared grain. | `identifier`, `key` |
| Grain and completeness | `join_cardinality_exceeded` | Join keys repeat on a side declared unique by the relationship cardinality. | `identifier`, `key`, `data.relationship`, `data.model`, `data.to_model`, `data.side_model` |
| Grain and completeness | `join_orphans_increased` | The unmatched share of a join rose by any amount over its baseline. | `identifier`, `join` |
| Grain and completeness | `declared_join_orphans` | A declared join has too many unmatched keys. | `identifier`, `join` |
| Grain and completeness | `no_rows` | An empty relation prevents measuring null fractions. | `identifier` |
| Grain and completeness | `fully_null_column` | Every row has a null in the column. | `identifier`, `column` |
| Grain and completeness | `mostly_null_column` | The column's null fraction crosses the warning threshold. | `identifier`, `column` |
| Semantic definitions and declarations | `definition_added` | A semantic definition appeared. | `data.kind`, `data.name` |
| Semantic definitions and declarations | `definition_removed` | A baseline definition is absent from the current read. Check reader warnings before inferring deletion. | `data.kind`, `data.name` |
| Semantic definitions and declarations | `definition_changed` | An existing semantic definition changed. | `data.kind`, `data.name` |
| Semantic definitions and declarations | `compiled_only_changed` | A compiled definition changed and its structure cannot be compared. | `data.kind`, `data.name` |
| Semantic definitions and declarations | `dangling_reference` | A semantic reference no longer resolves. | `data.semantic_model`, `data.role`, `data.name`, `data.columns`, `data.metric`, `data.missing_measure`, `data.missing_metric` |
| Semantic definitions and declarations | `broken_relationship` | A semantic relationship names a missing model or column. | `data.relationship`, `data.semantic_model` |
| Semantic definitions and declarations | `semantic_vendor_changed` | The semantic provider changed across snapshots. | one per report |
| Semantic definitions and declarations | `semantic_format_changed` | The semantic representation changed and prevents direct comparison. | `data.path` |
| Semantic definitions and declarations | `dimension_cardinality_changed` | A dimension's distinct count crossed a drift threshold. | `data.semantic_model`, `data.dimension` |
| Semantic definitions and declarations | `declaration_added` | A model or column gained a declaration. | `data.layer`, `identifier`, `column` |
| Semantic definitions and declarations | `declaration_removed` | A model or column lost a declaration. | `data.layer`, `identifier`, `column` |
| Semantic definitions and declarations | `declaration_changed` | A declaration field was added, removed or changed. | `data.layer`, `identifier`, `column`, `data.field` |
| Project verification | `project_does_not_compile` | dbt could not compile the project. | one per report |
| Project verification | `node_failed` | A dbt node failed. | `identifier`, `data.unique_id` |
| Project verification | `node_skipped` | A node was skipped during execution. | `identifier`, `data.unique_id` |
| Project verification | `node_warned` | A dbt node finished with a warning. | `identifier`, `data.unique_id` |
| Project verification | `no_relation` | A model has no corresponding warehouse relation. | `identifier` |
| Project verification | `column_missing` | A documented column is absent from the built relation. | `identifier` |
| Project verification | `column_undeclared` | A built column is absent from the column declaration. | `identifier` |
| Project verification | `column_type_mismatch` | A built column's type disagrees with its declaration. | `identifier` |
| Project verification | `grain_broken` | A model violates its expected grain. | `identifier`, `key`, `data.source` |
| Project verification | `row_loss` | A model lost rows relative to its driving input. | `identifier` |
| Project verification | `row_fanout` | A model multiplied rows relative to its driving input. | `identifier` |
| Project verification | `foreign_key_orphans` | A foreign key has unmatched references. | `identifier`, `column`, `data.to_model`, `data.to_column` |
| Project verification | `join_no_match` | No eligible row matched the join. | `identifier`, `join`, `data.side`, `join_input` |
| Project verification | `join_zero_overlap` | The unmatched share reached the severe join threshold. | `identifier`, `join`, `data.side`, `join_input` |
| Project verification | `join_orphans` | Unmatched rows violate the join policy or warning threshold. | `identifier`, `join`, `data.side`, `join_input` |
| Project verification | `join_field_all_null` | A field supplied by a join is entirely null. | `identifier`, `column` |
| Project verification | `join_field_newly_null` | A joined field is entirely null after a previous profile found values. | `identifier`, `column` |
| Declared facts and history | `additivity_contradicted` | A declared additive measure behaves like a balance or running total. | `identifier`, `column` |
| Declared facts and history | `range_out_of_bounds` | Non-null rows fall outside a declared range. | `identifier`, `column` |
| Declared facts and history | `metric_out_of_bounds` | A metric's value over its declared period is outside its declared limit. | `identifier` |
| Declared facts and history | `unit_out_of_range` | A fraction falls outside 0 to 1, or all observed percentages fall within 0 to 1 and may use the wrong scale. | `identifier`, `column` |
| Declared facts and history | `date_format_mismatch` | Non-null text is not a date in the column's declared format. | `identifier`, `column` |
| Declared facts and history | `population_contradicted` | Rows violate a declared population filter. | `identifier`, `column`, `data.includes`, `data.excludes` |
| Declared facts and history | `parent_population_missing` | Expected parent keys are absent from the model. | `identifier` |
| Declared facts and history | `parent_population_unexpected` | Model keys are absent from the declared parent. | `identifier` |
| Declared facts and history | `population_delta` | Comparison with an inferred parent found a population difference to resolve. | `identifier` |
| Declared facts and history | `freshness_exceeded` | The latest observation exceeds the allowed lag. | `identifier`, `column` |
| Declared facts and history | `deadline_missed` | The model missed its declared freshness deadline. | `identifier`, `column` |
| Declared facts and history | `future_values` | Values are later than the warehouse's clock in a column declared `not_future`. | `identifier`, `column` |
| Declared facts and history | `raw_log_column_missing` | A declared raw log names a column its relation does not have. | `identifier`, `column`, `data.field` |
| Declared facts and history | `raw_log_key_null` | Rows of a declared raw log have no record key. | `identifier`, `column` |
| Declared facts and history | `raw_log_load_stale` | A raw log's latest complete load is older than its declared limit, or it has none. A load that starts ahead of the clock does not count. | `identifier` |
| Declared facts and history | `temporal_transition_count_mismatch` | A transition count disagrees with the declared history. | `identifier` |
| Declared facts and history | `temporal_latest_transition_mismatch` | The latest target transition time disagrees with history. | `identifier` |
| Declared facts and history | `temporal_first_attainment_mismatch` | The first target attainment time disagrees with history. | `identifier` |
| Declared facts and history | `temporal_population_missing` | Expected history entities are missing from the model. | `identifier` |
| Declared facts and history | `temporal_population_unexpected` | The model includes entities outside the history population. | `identifier` |
| Declared facts and history | `temporal_provenance_contradicted` | The timestamp source conflicts with the declared time basis. | `identifier` |
| Orchestration | `deadline_unreachable` | The schedule cannot meet a declared deadline. | `identifier` |
| Orchestration | `orchestration_unloadable` | The orchestration code location failed to load. | `identifier` |
| Orchestration | `root_untriggered` | A root asset lacks a trigger. | `identifier` |
| Orchestration | `schedule_entry_dangling` | A schedule entry references a missing target. | `identifier`, `data.kind` |
| Orchestration | `deadline_at_risk` | The observed timing puts a deadline at risk. | `identifier` |
| Orchestration | `deadline_unchecked` | A deadline risk assessment could not be completed. | `identifier` |
| Orchestration | `orchestration_definition_changed` | An orchestration definition changed since the snapshot. | `identifier` |
| Orchestration | `orchestration_stale` | The schedule no longer matches the declarations. | `identifier`, `data.kind` |
| Orchestration | `schedule_hand_edited` | A generated schedule entry was edited by hand. | `identifier`, `data.kind` |

<!-- drift-codes:end -->

## The query firewall

`explore query` executes SQL the agent wrote; the engine generates nothing and
only refuses or bounds. A call may carry several statements, and the gate below
runs over each of them separately: batching buys call count and nothing else.
The gate, in order:

1. **Parse, don't trust.** A single read-only SELECT per statement, structurally
   checked. Writes, DDL, PRAGMA and DESCRIBE are refused (introspection goes
   through `inventory`/`profile`), and so is multi-statement input *inside one
   string*: `"select 1; select 2"` stays refused whether it arrives alone or
   alongside other arguments. Separate arguments are the supported way to ask
   several questions, because they keep the statement boundaries explicit
   instead of asking the parser to find them. A call to a function that reads
   outside the relations a statement names is refused by name wherever it sits,
   projection, FROM or subquery: server files (`pg_read_file`, DuckDB
   `read_csv`/`read_parquet`/`read_text`, `glob`), URLs and object stores
   (ClickHouse `url`, `s3`, `hdfs`), other databases (`remote`, `mysql`,
   `postgresql`, `dblink`, BigQuery `EXTERNAL_QUERY`), and SQL held in a string
   (DuckDB `query`, Trino `system.query`, Postgres `query_to_xml`). The reason is
   `unapproved_function`. No setting lifts it, `guards.approved_functions`
   included, because a setting that could would live in a file an agent may
   write.
2. **Resolve against the cache, then against the connection.** Every table and
   column must exist in `.dex/cache.json`, because profiling is what makes the
   PII policy computable and the firewall cannot judge a column whose flags it
   does not have. That holds for every table the statement reads, not only the
   ones it projects from: a subquery under WHERE, EXISTS, IN, HAVING, a join's
   ON or ORDER BY is resolved the same way, since a table nobody profiled is
   still an oracle over its values when it is only used as a filter. What
   follows from a cache miss is not a refusal, though: the
   object is looked up in the live inventory, and if the connection has it, it is
   profiled and the query then runs. This covers the case no amount of upfront
   exploration can, a relation built since the last inventory (a model `dbt run`
   just created), which is neither profiled nor inventoried.

   Three states trigger the profile: never profiled, present but inventory-only
   (no column detail), and profiled against a column signature the warehouse has
   since changed. Age does not: a cached profile whose columns still match is
   reused however old it is, so a probe never silently becomes a re-scan.

   The scan is disclosed, never silent. The result warns, naming what was
   profiled, and `data.profiled_on_demand` lists it for a machine reader. The
   profile is a full one, same detection, same `pii_overrides`, same cache write,
   so the flags governing the query are the flags a deliberate `explore profile`
   would have produced. On a metered connector it is priced rather than implied:
   a single handshake covers profiling those objects and running the statements,
   itemized per table alongside a `(the statement itself)` entry (or one
   `(statement N)` entry each when the call carries several), and the confirmed
   call does both. A call is resolved as one set, so two statements over the same
   cold table pay for one scan rather than two. If the guard then refuses a
   statement anyway, the profile is still saved and the refusal says so, so a
   corrected query does not pay for it twice.

   An object the connection does not have is still refused, and only the
   statements that named it. The message names the connection rather than the
   cache, because no amount of profiling puts an absent object into it. A
   statement already refused is never scanned for: the objects worth profiling
   are the ones a statement that can still run will read.
   `--no-auto-profile`, or `auto_profile: false` in
   `.dex/config.yml`, restores the strict prerequisite: the original refusals
   word for word, and no connection opened to produce them.

   `explore cluster` resolves its object the same way, with one difference in
   pricing that its shape forces. Its sample statement is built from the feature
   columns, which come out of the profile, so the profile is priced first and the
   sample passes a mid-command gate afterward: a budget too small for the sample
   returns `needs_confirmation` with the profile already saved, rather than
   refusing and discarding it.
3. **Classify the projection.** Output may carry values only from columns the
   PII policy clears, which is what the profiles gathered in step 2 are for:
   the firewall cannot judge a column whose flags it does not have. Which
   aggregates carry a value out, what a sub-threshold flag does, and how a human
   clears one are in [`pii-policy.md`](pii-policy.md). Filters, join conditions,
   GROUP BY and ORDER BY are unrestricted: values flow in, not out.
4. **Bound the result.** LIMIT is clamped (default 50 rows), long cells are cut
   (default 256 chars), the payload is byte-capped (default 16 KiB), at most 10
   statements ride in one call, and every cut is announced in `notes`. A watchdog
   interrupts queries that outlive their time budget (default 30s). All of them
   are configurable under `query:` in `.dex/config.yml`; `auto_profile` sits at
   the top level instead, because `explore cluster` honors it too. The byte cap
   is the one that follows the call rather than the statement, because it is the
   one protecting agent context: a call answering ten statements must not emit
   ten times what one statement is allowed.

   In values-free mode a statement is first held to the aggregate-only shape (one
   row of allowlisted aggregates, no column-keyed GROUP BY, no DISTINCT, LIMIT,
   ORDER BY or window), before anything is opened or profiled, and its result is
   held to one untruncated row of numbers afterwards: the mode refuses rather than
   cuts. See [`values-free-mode.md`](values-free-mode.md).
5. **Record.** Every decision, allowed, refused, or failed, is appended to
   `.dex/queries.jsonl` (SQL text and counts, never result values). An allowed
   query that projected sub-threshold flagged columns records those warnings
   under `pii_warnings`, so the audit trail keeps every such projection findable.
   A decision that profiled first records the objects under `profiled_on_demand`
   (and `profile_planned` on a `needs_confirmation`), so a scan is as findable in
   the ledger as a spend. One entry per statement whatever the call carried; a
   call carrying several adds `batch_index` and `batch_size` to each and gives
   them all one timestamp, so an auditor can see that six statements were one
   authorization event rather than six. In values-free mode a refused or failed
   entry's `reason` is the error's code, never its words.

Results are row-major (`columns`, `cells` as a list of lists, `row_count`,
`truncated`, `notes`), which is cheaper in tokens than records and keeps the
envelope sanitizer's list-of-dicts raw-row rule intact as a backstop.

A call carrying one statement puts that shape directly in `data`. A call carrying
several puts one entry per statement under `data.results`, each with the same
keys plus `index`, `status` (`ok`, `refused`, `failed`, `skipped`), `error`,
`reason`, `stage` (see the envelope rules below), and the source `line` when the
statement came from `--sql-file`;
`statement_count`, `ok_count` and `failed_count` sit beside them. A statement
that failed makes the envelope's own status `error` while every answer stays in
`data`, the same way `transform build` reports a run that failed partway: an `ok`
envelope carrying a guard refusal would be the weaker claim, and dropping the
answers to report the refusal would discard work already paid for.

`--across <ds,ds,...>` (comma-separated, repeatable) asks one question of mirrored
environments: dev, qa and prod copies of the same datasets. Every statement names
its dataset as `{ds}` and runs once per target, so this is two statements in one
call:
`dex explore query "select status, count(*) from {ds}.orders group by 1" --across dev_raw,prod_raw`.
They are ordinary statements to everything downstream: each is adjudicated by the
firewall against its own relation's profile and PII flags, and the whole call is
priced in one handshake and profiled once. Each entry in `data.results` adds
`target` and `template` (which of the caller's statements it came from), the
entries run template by template so the variants of one probe sit together, and
`data.across` lists the targets in the order given. A refusal names its target
(`statement 2 (target qa_raw) refused: ...`). A target must be a plain dataset
name (letters, digits, `_`, `-`, dot-separated for a qualified one), since it is
substituted into the SQL; a statement with no `{ds}`, a repeated target, and a
call whose statements times targets exceeds `query.max_statements` are refused
before anything runs. A call without `--across` reports neither key.

The caps follow the call rather than the statement where the difference matters.
`query.max_rows` and `query.max_cell_chars` bound each statement;
`query.max_payload_bytes` is the budget for the whole call, spent in statement
order, so several statements cannot emit several times what one is allowed; and
`query.max_statements` (default 10) bounds how many a call may carry at all.

## The envelope

Every command prints one object of this shape (`exmergo_dex_core.envelope`):

```json
{
  "status": "ok | not_implemented | error | needs_confirmation",
  "data": {},
  "cost": {
    "estimate": null,
    "ceiling": null,
    "paradigm": "bytes_scanned | compute_time | db_load | hosted | free_local | null",
    "estimate_quality": "exact | approximate | unknown | null",
    "unit": "bytes | seconds | null",
    "unpriced": ["<code>", "..."] | null
  },
  "warnings": [],
  "diffs": [],
  "errors": []
}
```

`cost.unpriced` names work the command runs that `estimate` leaves out, so any
entry makes the estimate a floor. It is `null` wherever nothing is claimed, which
is every command but a `transform build` on a billed connector that left work out
of its estimate. A build names three kinds:

- the Elementary package's hooks or tests (#1309);
- `build_nodes`: compiled nodes the connector could not price, usually tests and
  models whose inputs a cold dev target does not hold yet (#1099);
- `verification`: `--verify` statements that could not be priced before the
  build (#1099). They are priced again after the build against the confirmed
  reservation and offered if they do not fit.

A free connector's build prices nothing and claims nothing.

In values-free mode `data.result_mode` is `"values_free"` on every envelope, and
an error envelope adds `data.code`, a stable code that quotes no value (see
[`values-free-mode.md`](values-free-mode.md)). Outside the mode neither key is
present.

Where a host pinned a cap on the daily ceiling, every envelope carries
`data.session_ceiling_cap`: `{"value", "unit", "source"}`, with `source` one of
`environment` (`DEX_SESSION_CEILING_CAP`) or `host` (`DexEngine`), and `unit`
null where the command resolved no connector. Without a cap the key is absent.

Rules the envelope enforces, all of them Tier-2 eval targets:

- **A warehouse's words, never a row's value.** An error, note, warning,
  `suppressed` reason or record that relays a warehouse's refusal keeps its
  words and masks the value a conversion, parse or range failure quotes
  (`Could not convert string <value withheld> to INT32`), on every connector
  and every surface. The policy and its limit are in
  [`pii-policy.md`](pii-policy.md#warehouse-error-text).
- **Cost before spend.** `cost` is a preflight estimate, and any command that
  would spend returns `needs_confirmation` until it is confirmed and budgeted.
  The handshake in full is in [`cost-controls.md`](cost-controls.md).
- **An estimate says how much it is worth.** `estimate_quality` is `exact` on
  BigQuery, where a dry run is what the job will bill, and `approximate` on every
  connector that models a run instead. `unknown` means dex tried to price the
  work and could not, so only the ceiling and the server-side per-statement cap
  are still binding; `null` means nothing was priced at all. Those last two are
  different states, and a caller that collapses them admits an unpriced command
  believing it was priced. `unit` spells out what the magnitude counts, derived
  from the paradigm so no command can report bytes and label them seconds.
- **The quality answers for the whole command.** A dry run is exact for each
  statement it prices, but a command that left work out holds a partial total.
  So `estimate_quality` follows `cost.unpriced` (#1099). Where `unpriced` names
  anything, `exact` becomes `approximate`, the floor that the estimate is, and a
  total of zero becomes `unknown`, since a floor of zero bounds nothing. With
  `unpriced` empty the connector's own verdict stands, so a fully priced BigQuery
  build is still `exact`. The rule is derived on the cost itself, so the ask,
  every refusal and the finished build agree, and so does the library's
  `Result.cost`.
- **A priced phase the caller did not request is an offer, not a refusal.** When
  a command's free half is a complete answer in its own right, the envelope is
  `ok` and the price of the optional half sits in `data.offer`, carrying the
  same estimate, breakdown, and `--confirm --budget` hint a refusal would.
  `maintain check` and `maintain semantic` are the two. The spend gate is
  unchanged (nothing runs without the confirmed re-issue) and `cost.estimate`
  stays unset, so a reader can keep treating a populated `cost.estimate` on an
  `ok` as settled preflight for work that ran. `needs_confirmation` stays
  reserved for work the caller asked for and has not authorized, which is the
  only case where dex is genuinely blocked.
- **`data.spend` reports settled spend for every billed command**, including
  `transform build`, and always matches what the same command appended to the
  ledger. It carries the connector's unit (`bytes_billed` or `seconds_billed`)
  plus `session_spent_today`, which is what the next command's cumulative
  ceiling will start from. A failed build reports it too: dbt bills for the
  statements it ran before it stopped.
- **And it is the only place spend is reported.** No command puts a billed
  magnitude anywhere else in `data`, and every command that can bill carries the
  unit key whatever it settled at, zero included. Both halves are the same rule:
  a key that exists on one command and not another is worse than one that never
  exists, because at the top of `data` a missing key reads as a value, and the
  value it reads as is zero. `transform build` used to stamp `data.bytes_billed`
  as well, so a caller reading that key saw a build's spend and read a `maintain
  check` that had just scanned 0.89 GB as free. Under-reporting spend is the one
  envelope defect that breaks the cost-governance guarantee rather than annoying
  the caller, so where a figure is genuinely unavailable the key reports `null`
  and a note says why, rather than rounding an unknown down to zero. Key parity
  across `transform build`, `maintain check`, `explore query`, `explore map` and
  `explore profile` is a contract test.
- **ClickHouse's paradigm depends on its declared deployment.** Config-free
  callers retain the backward-compatible `db_load` default; an effective
  `clickhouse.deployment: cloud` uses `compute_time`. Cloud keeps seconds as the
  binding ceiling and ledger unit, and adds approximate compute-unit-hours from
  live per-replica memory plus optional USD from the configured price. Missing
  or partial capacity refuses before billed work.
- **Trino is guarded as `db_load` in cluster-seconds.** `trino.deployment:
  galaxy` is accepted by config validation, so the committed shape is final,
  but refused by `connect`, the dev-target preflight and `transform init`,
  with `compute_time` named as the paradigm it would need; a `self_hosted`
  declaration reaching a `*.galaxy.starburst.io` host is refused too.
- **Spend, the ledger, and the daily ceiling are governed by
  [`cost-controls.md`](cost-controls.md).** That file owns the
  `.dex/spend.jsonl` row shape, how reservations and settlements net, the
  cumulative `budget.session_ceiling` and its one-time ask, and what a ledger
  that cannot be read does to a billed command. This section states only what
  the envelope carries.
- **`cost.paradigm` names the connector the command ran against**, not what the
  command happened to cost. A free metadata command on BigQuery reports
  `bytes_scanned` with a null estimate, so a caller learns what a billed command
  will cost in before running one. `free_local` is DuckDB's own paradigm and a
  positive claim that the connector bills nothing; when no connector was
  resolved the field is `null` instead. A refusal carries the paradigm, the
  estimate, and the ceiling that bound it, so "was this refused over money?" is
  answerable from the structured fields without parsing the error prose.
- **A warehouse refusal names the door it came through.** A statement the
  warehouse itself refused reads `reason: execution_failure`, and on a connector
  that can tell where the refusal happened, `data.stage` says which. `plan`: the
  warehouse would not plan the statement (on BigQuery, the dry run or the job
  insert answered 400), so nothing ran, nothing was billed, and the same
  statement will be refused again until it changes. `run`: it planned, ran, and
  failed, so it may have billed, and the failure can depend on the data or on
  resources rather than on the SQL. BigQuery is the one connector that sets it
  today. The key is absent, never null, on every other error envelope: a
  refusal from a connector that cannot tell its doors apart, and every refusal
  that is not the warehouse's. A multi-statement `explore query` reports each
  statement's verdict in its own `data.results` entry, so `stage` sits there
  beside that entry's `reason`, and is null on a statement that answered, one a
  guard refused, and one whose connector named no stage, the same way `reason`
  and `error` are always present in that shape. The error text is the same
  whichever door it was, so a
  host that matched on it keeps working and one that branches on the field no
  longer has to.
- **`connection` names the target that answered.** Its connector, safe target
  coordinates, and resolution source are stamped once at the CLI boundary so
  individual command handlers cannot omit or reshape them. The sanitizer scans
  this block as well as `data`; credentials remain forbidden even if a future
  connector accidentally places one among its target coordinates.
- **Diffs, not silent writes.** Proposed changes appear in `diffs`; being there
  does not apply them. The user applies through their normal review and PR flow.
- **The config file speaks through `reason` and `warnings`.** A `.dex/config.yml`
  no command can load (it does not parse, or a value fails the schema) refuses
  every command except `config` with `reason: configuration`, naming each setting
  and its line rather than repeating the validator's own text. A key dex does not
  read, a key written twice, or a credential-like key does not refuse anything:
  each rides the envelope's `warnings`, so a typo in a setting is never a setting
  that silently does nothing. `dex config validate` reports all of them at once,
  and `dex config unset <key>` removes one.
- **Two engines on one `.dex/` are named, not refused.** The project's own pin of
  `exmergo-dex-core` is read from the nearest `uv.lock` (a registry entry) or
  `pyproject.toml` (an exact `==` requirement) at or above the dex root, up to the
  enclosing git repository. When it names a different release than the running
  engine, every envelope, the `config` verbs included, carries one warning naming
  both versions and the file. A dev segment and a local label are ignored, so two
  commits of one unreleased version agree. `cache.json` (`provenance.tool_version`)
  and `snapshot.json` (`tool_version`) record the release that wrote them, `null`
  where it is unknown, and never the `0.0.0` a build without `.git` used to stamp.
  The explore commands that fold a prior cache into their own, and every drift
  axis that reads the baseline, warn when that document came from another
  release. A stamp of `null` or `0.0.0` records no claim and is never compared.
- **No secrets, no uncleared values.** `data` is scanned before printing
  (`envelope.sanitize`): a secret-like key or a record-shaped raw-row payload is
  a hard failure, never a silent scrub. Result values appear only in `explore
  query`'s columnar payload, and only after the query firewall has proven they
  come from profiled, PII-cleared columns. `diffs` is not scanned the way `data`
  is, so a `config` diff withholds its own: any value under a credential-like
  name, including one on a context line, reads `<withheld>`. This is a
  release-blocking safety guarantee.

### Versioned payloads

A payload Dex publishes a JSON schema for (the `data` of `explore lineage` and
`explore shape`, and the
Dagster entries `dex_diagnosis`, `dex_observation` and `dex_verify`) names its
contract with `schema` and `schema_version`, and the schema ships in the package
under `exmergo_dex_core/schemas/`. A version grows only by addition: a new
optional field at any level, or a new value of any code. Its schema therefore
accepts keys it does not list, and each code lists its known values without
refusing others, so a consumer holding the schema from an earlier release keeps
validating what later releases add. A consumer ignores a key it does not know
and treats a code it does not know as unknown. A removal, a rename, a change of
type or a change of meaning moves the version, and the old schema keeps shipping
as released.

`explore shape` follows this from version 1, and `explore lineage` from version
2. Lineage's version 1 and the Dagster schemas at version 1 were written closed
(every object refuses unlisted keys, every code refuses unlisted values), so an
added field fails a copy of them; each moves to an open version at its next
change. Dex's own tests hold its output to a closed variant of the current
schema (`exmergo_dex_core.explore.lineage.strict_schema()`), which catches a
misspelt field or an unlisted code in Dex's output and is no consumer's
contract.

## Why this is the first artifact

Because every skill, test, and benchmark depends on it, the contract was locked
before the engine logic was built, and the subcommands fill in against this
fixed boundary. Exploration, authoring, and maintenance are live today.
