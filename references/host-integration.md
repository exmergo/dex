# Running the lifecycle across more than one process

dex is designed for one process holding one project directory: you explore, you
plan, you apply, you build, and the whole thing shares a working tree and a
`.dex/` store. That is the right shape for an interactive user and for an agent
driving the command contract, and nothing here changes it.

Some applications split that lifecycle up. Planning runs where the model runs.
Application runs offline, in a disposable checkout with no network and no
credential. The build runs in a sandbox that holds only a dev warehouse
credential. Each boundary exists because something on the far side is not
trusted, so nothing may cross it except data the receiving side can verify for
itself.

That host has four questions the interactive path never has to answer:

1. What exactly does this plan change, and is the plan I am about to apply the
   plan that was authored?
2. What does this change depend on, and did resolution actually finish?
3. Does this change contain executable or authority-bearing content, as opposed
   to declaring something?
4. Did the build that just reported success actually validate this change?

This document is how to answer them without writing a second SQL parser, dbt
resolver, semantic classifier, or cost engine. A second implementation of any of
those will disagree with dex's, and the disagreements surface as wrong policy
decisions rather than as errors.

## One import

```python
from exmergo_dex_core.host import (
    BuildOutcome,
    DependencyPolicy,
    verify_plan_document,
    conformance_vectors,
)
```

`exmergo_dex_core.host` re-exports the contract. Every name in it is the same
object the engine uses internally, so a host and the engine cannot disagree about
what a plan digest is or about what makes a build validated. It is a door, not a
second implementation, and it deliberately contains no way to *run* anything: the
verbs stay on `DexEngine`, which owns the connection, the store, and the guards.

The offline half imports cleanly on a bare install with no connector extra, which
is what a disposable checkout with no warehouse client actually has.

## 1. A plan you can carry

`DexEngine.plan()` stores a plan under `.dex/plans/`. `export_plan()` turns it
into a document:

```python
with DexEngine.from_repo(repo) as engine:
    result = engine.plan("define a revenue metric", edits=edits)
    exported = engine.export_plan(result.plan_id)

document = exported.plan  # send this wherever
digest = exported.digest  # send this through a channel you trust
```

The document carries every edit's operation, kind, preimage hash, content hash,
content, project-relative path, and classification, plus a digest over the whole
plan. `transform export` is the same thing on the command line.

Where the authoring side must not run repository-controlled code (Jinja, macros,
project hooks), store the plan with `no_parse=True` (`transform plan --no-parse`,
#1517). No dbt process starts: the parse gate, the parse of a declared mart's
derivation and compilation are skipped, while every structural check still runs
(admission, placement, deletions, the PII and secret guards, hash pinning, the
diffs). A model with Jinja control flow is refused, since only a compile can
check it, so plan that one where dbt may run. Parsing the post-change project
is then the sandbox's job, for example with
`transform build --target dev --for-plan-file plan.json` after the apply.

```python
with DexEngine.from_repo(repo) as engine:
    result = engine.plan("stage orders", edits=edits, no_parse=True)
    exported = engine.export_plan(result.plan_id)
```

Applying it needs a repo root and nothing else: no plan store, no connector, no
cache, no dbt, no network.

```python
with DexEngine.from_repo(sandbox) as engine:
    applied = engine.apply_plan_document(document, expect_digest=digest)
```

```bash
dex transform apply --plan-file plan.json --expect-digest sha256:...
```

### What the digest is, and what it is not

The digest proves a document is internally consistent. Recompute every content
hash from the content carried, recompute the digest from those, and a byte
changed anywhere fails.

**It is not a signature, and it cannot be.** Anything that can rewrite the
content can rewrite the digest beside it. The host closes that gap by carrying
the digest across the boundary through a channel it trusts and passing it as
`expect_digest`. That is the one place authenticity can live, because only the
host knows which channel that is. A digest presented as tamper-proof is worse
than no digest, since it invites skipping the pinning that does the work.

The project directory a document names has to resolve inside the repository it is
applied in, pinned or not. An absolute path, a `..` that walks out and a symlink
that points out raise `PlanDocumentError`, and nothing is written.

Three refusals, and they are different:

| what happened | what you get |
|---|---|
| content changed, hashes untouched | `PlanDigestMismatchError` naming the path |
| content, hash, and digest all recomputed | verifies on its own terms; refused against `expect_digest` |
| the applying checkout edited the file first | a conflict, `needs_confirmation`, nothing written |

The third is propose-don't-impose reaching across a process boundary. A human
edit in the *applying* checkout is authoritative there exactly as it is in the
authoring one, and one conflict withholds the whole plan rather than the
conflicting edit.

### What is deliberately not in the digest

Not `created_at`, because a plan id is already content-addressed and two
identical changes authored an hour apart are the same change. Not
`engine_version`, because an engine upgrade must not invalidate a digest a host
pinned before it. Not the classification, because that is derived, and a later
engine that reads a hook it used to miss would otherwise change the digest of a
plan whose bytes never moved.

The same plan exported from two checkouts of one source state is byte-identical.

## 2. What the plan depends on

```python
grounding = engine.ground(plan_id).data()
```

```bash
dex transform ground <plan-id>
```

Repo-only and free on every connector: it reads the project's files and the
compiled artifacts and opens no connection.

The verdict leads the payload, because a long dependency list gets read from the
top and sometimes cut from the bottom, and the honesty must not be what is lost:

```json
{"completeness": "partial",
 "limits": ["packages are declared but not installed, so package contents were
             not scanned; run `transform deps` first"],
 "unresolved": [{"path": "models/marts/dyn.sql", "line": 2, "form": "ref_call",
                 "kind": "model", "reason": "dex could not resolve this
                 reference statically"}],
 "ambiguous": [],
 "missing": [{"kind": "model", "name": "stg_order", "used_in":
              ["models/marts/orders.sql"]}],
 "freshness": {...}, "binding": {...},
 "relations": ["dev.main.stg_orders"], "dependencies": [...]}
```

**"No dependencies" and "resolution did not finish" are different answers.** An
empty `dependencies` with `completeness: complete` and `limits: []` means the
plan reads nothing. An empty one with `completeness: unresolved` means dex could
not see. A host that reads the first when it should have read the second admits a
change nobody checked, which is why `completeness` is computed from the limits
rather than asserted.

**Three findings, and only one of them is about dex.** `unresolved` is a
reference dex read and could not name, such as `ref(var('x'))`. `ambiguous` is a
name more than one thing defines. `missing` is a name nothing defines once the
plan lands: `ref('stg_order')` for a model called `stg_orders`, a source table
nobody declared, a metric reading a measure that does not exist. `unresolved` and
`limits` lower `completeness`, because they mean dex did not finish. `ambiguous`
and `missing` do not, because dex finished and found a problem with the plan. So
a host admitting a change requires `completeness: complete` *and* `missing: []`.

`missing` is never a guess. Where part of the project went unread (a declared
package that is not installed, a package set the plan itself changes, a YAML file
that does not parse), a name with no definition is left out of `missing` and a
limit names it and says why, which makes the answer `partial`. A two-argument
`ref('core', 'x')` is never reported missing either, because it can name another
dbt project that dex does not read.

Each dependency says where its definition lives once the plan lands, in
`defined`: `plan` when a file the plan writes defines it (a rewrite counts),
`project` for a file the plan leaves alone, `package` when only an installed
package does (`package` then names it), or `missing`. That is independent of
`relation`, which is where dex could see the name built. Without a compiled
manifest every `relation` is absent, and `defined` still answers. It is absent
where dex makes no claim: columns, macros and vars the project does not declare
(dbt's own macros and `--vars` are invisible to a static read), and names only the
compiled semantic catalog knows.

**Staleness sits beside completeness, not inside it.** A fully resolved graph
read out of a manifest older than the model sources is complete and stale at
once, and collapsing the two makes a caller choose which fact to lose.
`freshness` carries the two timestamps so the caller judges rather than
inheriting a threshold.

`binding` fingerprints the plan, the source tree, the effective configuration,
the package inputs, and the engine version. None of them is a security control on
its own; together they are what makes a later mismatch visible instead of silent.

A metric resolves through its measures to its semantic model and on to the
relation that model sits on, which is how "which table is behind this change"
gets answered without a second resolver. A semantic model the plan adds needs no
compiled catalog: its own entities, dimensions and measures are `defined: plan`,
and what they sit on is a dependency of the plan like any other.

## 3. What the edits contain

```python
classification = engine.classify(plan_id)
```

```bash
dex transform classify <plan-id>
dex transform classify --edits-file edits.json   # before anything is planned
```

The verdict is computed from content and operation only. The declared `kind` and
the filename are supplied by whoever authored the edit and describe where the
file goes; a host deciding whether a change may be applied offline is asking what
is in it. A caller passing a kind that contradicts its own content gets the
content's answer.

| class | what it means |
|---|---|
| `declarative` | statements of fact the build reads |
| `executable` | content that runs, or makes something else run |
| `authority_bearing` | content that confers rights rather than running |
| `data` | values, not instructions |
| `unknown` | dex could not read it |

Two rules matter more than the taxonomy. **Unparseable content is `unknown`,
never `declarative`**: a classifier that fell back to "declarative and safe" on
anything it could not read would be most confident exactly where it understood
least. And **a signal is reported even when it did not decide the class**, so a
document carrying both a hook and a grant classifies as executable with the grant
still listed, because a host applying its own policy needs the evidence rather
than the verdict alone.

Some files decide which code a later build runs, or as whom, without a hook in
sight, and they are classified by what they hold rather than by their name:

| content | class | signal |
|---|---|---|
| a `packages:` entry (`packages.yml`, `dependencies.yml`) | `executable` | `dependency_hub` (detail `package@version`), `dependency_git`, `dependency_local`, `dependency_tarball`, `dependency_private` |
| top-level `dispatch:` or `flags:` (`dbt_project.yml`) | `authority_bearing` | `dispatch`, `flags` |
| a profile with `outputs:` (`profiles.yml`) | `authority_bearing` | `profile`, naming the profile |
| a guard, budget, limit, clearance, connector or semantic key (`.dex/config.yml`) | `authority_bearing` | `dex_config`, naming the key |
| `env_var('NAME')` anywhere in jinja | `authority_bearing` | `env_var`, naming the variable |
| `env_var(...)` with a computed name | `unknown` | `env_var_computed` |

`dbt deps` fetches whatever a dependency names and the next build runs its
macros, so a hub package pinned to an exact version is still `executable`; the
signal's detail is there so a host can choose to admit one. An `env_var()` read
puts a value from the dbt child's environment, which is the agent's, into
whatever the file renders into: `target/manifest.json`, docs, and with
`persist_docs` the warehouse's own comments.

The case worth having: two YAML files in one plan, both authored as
`kind: schema_yml`, one of them carrying a `post-hook`. Identical kind, different
verdicts, and the signal names the exact YAML path.

## 4. What the build established

```python
result = engine.build(target="dev", for_plan_document=document)
result.evidence["outcome"]
```

```bash
dex transform build --target dev --for-plan-file plan.json --confirm --budget N
```

To inspect the graph in the build checkout, keep the same document and the
build artifacts, including Dex's `dex_node_runs.json` and verification history.

```bash
dex transform export <plan-id> | jq '.data.plan' > plan.json
# Transfer plan.json to the build checkout and pin its digest independently.
dex transform apply --plan-file plan.json --expect-digest "$DIGEST"
dex transform build --target dev --verify --for-plan-file plan.json
# On a billed connector, inspect the envelope. If it asks for confirmation,
# obtain spending approval and rerun with --confirm --budget "$LIMIT".
# Read lineage only after the actual build attempt.
dex explore lineage --for-plan-file plan.json
```

The Python equivalent is `engine.lineage(for_plan_document=document)`.
No authoring store is required. Before building, Dex checks the edited files
against the document and records the time of that observation. It links
the digest to each attempted node only when dbt's log and results identify
the same invocation. Dex rechecks the edits when dbt returns. A mismatch at either boundary
withholds the binding, including when a cold checkout rewrites a package path.
Use an exclusive checkout and trusted artifacts. These checks cannot detect a
concurrent edit reverted during execution.

Before publishing, check the lineage warnings for the requested selection.
Shared CLI notices can precede the corresponding sentences in `warnings`.
Read the records directly so a new code or a wording change needs no update.

```python
# data is the successful lineage payload, or engine.lineage(...).data()
records = data.get("warning_codes")
if records is None:
    raise ValueError("This producer predates structured warning reporting")
if any(record["leaves_out"] for record in records):
    raise ValueError("Lineage may be incomplete")
if any(value for key, value in data.items() if key.startswith("elided_")):
    raise ValueError("Request full lineage to lift the caps")
```

These checks cover warnings and caps. Check `selection.unmatched` separately
when every requested selector must resolve.

For each edited or reached node, lineage reads the latest attempt
still visible in the artifacts. A direct dbt invocation can overwrite another
direct run's results, leaving only an older Dex record. This is a snapshot of
the surviving evidence, without a complete history of external runs. A later
unrelated attempt on that node, missing binding or older record without a
digest gives `unchecked` with `build_not_bound`. No attempt gives `never_built`.
Success requires an execution completion strictly after the edit check.
A bound skip or failure can still report `skipped` or `build_failed` when dbt
omits execution timing. Only a matching sweep covering the model establishes
`verified_for_plan`. Comparisons remain `evidence_not_in_document` and
`plan.applied` remains false because the document has no recorded apply time.
These facts describe the build, without attesting to later file changes.

`BuildResult.success` is unchanged and still means dbt's process outcome, which
is the right meaning for a command line and the wrong one for a host: a build
whose selection matched no nodes exits zero, and so does a build of a model the
change never touched. `evidence.outcome` is what tells them apart.

| outcome | what happened |
|---|---|
| `validated` | everything required ran and passed, against current artifacts |
| `empty_selection` | the selection matched nothing |
| `unrelated` | nodes ran, and none of them was required by this change |
| `partial` | some required nodes built and some did not (absent from run results, or present without succeeding) |
| `failed` | a node errored, or a test returned rows |
| `skipped` | every node was skipped, usually behind a failed parent |
| `indeterminate` | nothing failed, and a node reported a status dex does not recognize |
| `stale` | it passed, and the tree it validated is not the one the plan describes |
| `not_run` | dbt never reached node execution |

`coverage` is how a semantic or schema change becomes checkable at all: a model
edit requires its own node, a `schema.yml` requires the nodes it documents, and a
semantic YAML requires the dbt model its semantic model sits on. It is absent
rather than empty when no plan was named, because an empty coverage block reads
as "nothing required was built", which is the opposite of "nobody asked".

Node statuses are read against an allow-list. `success` (a model, seed or
snapshot) and `pass` or `warn` (a test) succeeded; `error`, `runtime error`,
`fail` and `failed` failed; `skipped` was not attempted. Any other status
(`partial success` from a microbatch model with a failed batch, `no-op`, or the
`unknown` a node without a status defaults to) is unrecognized: it never counts
as built, never lets a run read `validated`, and is not reported as a failure.
The outcome is `indeterminate`, and `data.completion.deliverables.unrecognized`
names such a deliverable. A document that claims `validated` over one is refused
by `verify_build_evidence`.

`generated` lists the relations of the models, seeds and snapshots that
succeeded in this run. A skipped or failed node's relation is never listed,
whatever an earlier run left of it in the target.

`coverage.covered` records presence in run results, including failed and skipped
nodes. Use `coverage.built` and `coverage.not_built` for successful execution:
they partition `required`, and missing nodes belong to `not_built`. A requirement
matching multiple versions is built only if every matched version succeeded.
Legacy documents omit this partition and deserialize it as `null`; outcome
recomputation and the artifact digests are unchanged.

With verification enabled, `verification.scope` lists successful models only;
`scope_not_built` names the other reported models. A model may be in scope even
when a test failed. Scope describes execution; `suppressed` still names checks
that could not run.

`result.prerequisites[].previous_run` adds the previous status and invocation
context, or `available: false` with a reason code. Completion blockers include
`previous_status` when known. Dex preserves this context before pricing compiles,
including across confirmation retries, without running a baseline build. It is
the last available build artifact for that target/runtime, with separate cold
history, and may describe a different selection or source tree. It never changes
`plan_relation` or establishes that the plan caused a failure.

`selection.complete` is `null` for a selector using dbt's graph operators or
method selectors. dex does not evaluate dbt's selector language, and a second
implementation of it would disagree with dbt's.

`result.completion` is the same answer in a bounded, typed form
(`host.BuildCompletion`, at most `host.COMPLETION_BUDGET_BYTES` serialized): the
required deliverables built, failed, skipped, missing and stale, what blocked
each one, which of them anything checked, what verification ran and suppressed,
and the declared obligations by status. It leads the CLI payload as
`data.completion`, ahead of the node lists, for a reader that may only see the
first few kilobytes. A host holding evidence from another process can rebuild it
with `host.summarize_completion(evidence, verification_payload)`; pass the
manifest's dependency edges as `graph` to name a skip's cause and a test's model.
It reports and never decides: `outcome` above is still the verdict.

`stale` deserves a note. The obvious reading is "the compiled artifacts predate
the sources", and that is reported as `stale_artifacts`, but it is close to
unreachable from a build that just ran, because a successful dbt build rewrites
its own manifest. The reachable one is `plan_drift`: a file the plan wrote no
longer holds what the plan wrote, so the build validated a tree the plan does not
describe. It fires on builds that otherwise look perfect.

## 5. What the sandbox may install, and what the provider will enforce

```python
engine.build(target="dev", dependencies=DependencyPolicy.REFUSE)
```

```bash
dex transform build --target dev --no-install-deps
```

The default installs missing packages post-gate, exactly as every build did
before this existed, so nothing an interactive user sees changes. `REFUSE` names
the declared-but-uninstalled packages and stops, before any subprocess and before
any pricing, which keeps the refusal free and stops a sandbox with no network
paying for a dry run of a build that cannot happen.

```
this build may not install dependencies, and these declared dbt packages are not
installed: dbt-labs/dbt_utils@1.3.0, calogica/dbt_expectations@0.10.4. Run
`transform deps` where the network is available, or bake dbt_packages/ into the
environment before the build
```

A declaration dex cannot check by name (a git URL names a repository, and dbt
installs under the package's own name) is reported separately rather than named
on a guess. `REFUSE` checks every declaration even when `dbt_packages/` is
non-empty, and stops on missing or unverifiable packages. This checks presence;
it does not verify lockfile versions or installed package contents. To verify
contents, `transform build --cold-deps` reinstalls into an isolated copy, builds from
it, and reports `data.cold_verification.installed_edits`; it may reach the network,
so a host selects it explicitly, and it is refused together with `--no-install-deps`.

`transform plan` never installs either. Where the plan needs dbt's parse or a
control-flow compile, it runs the same presence check against the tree as the
plan leaves it, and refuses with `MissingPackagesError` (lead: "a plan installs
nothing"). A package the plan's own `packages_yml` edit declares is refused as
its subclass `PlanDeclaresMissingPackagesError`, whose `declared_by_plan` names
them and whose message gives the route: the `packages_yml` edit as a plan of its
own (it needs no parse), applied, `transform deps`, then the rest (#1166). Both
are `PrerequisiteError`s, but only the parent clears with `transform deps` and a
retry: the subclass needs the `packages_yml` plan applied first, which is why it
is a type of its own.

```bash
dex transform preflight
```

reports what the *warehouse* will enforce on the statements the build runs, read
from the project's rendered `profiles.yml` rather than from what dex would have
written:

```json
{"connector": "bigquery", "binding": true, "estimate_quality": "exact",
 "controls": [{"name": "maximum_bytes_billed", "binds": "statement",
   "source": "profile", "unit": "bytes", "value": 500000000,
   "detail": "written into profiles.yml when the project was initialized, from
              the ceiling configured then; a later --budget does not move it"}],
 "unsupported": ["no server-side wall-clock cap on a build statement: ..."]}
```

`binding` is the headline, and it is `false` more often than expected. A project
initialized before a ceiling was committed has a dev target that looks entirely
healthy and no provider-side cap at all, and this is the command that says so.
**A target named `dev` is not by itself evidence of anything.**

On DuckDB `binding` is always `false`, and the report says why: there is no
provider. The read-only open is a real guarantee and it bounds what dex reads,
not what a dbt build writes to the dev target.

Free and connectionless on every connector.

### Named statement refusals

`NotSelectOnlyError` carries a `reason`. sqlglot funnels `CALL`, `EXEC`, and
`EXECUTE IMMEDIATE` into one catch-all node, so a message quoting the node class
tells a host nothing it can branch on:

`multi_statement`, `write`, `ddl`, `stored_procedure_or_call`, `dynamic_sql`,
`unapproved_function`, `not_a_query`.

`guards.approved_functions` in `.dex/config.yml` turns on an allowlist over the
functions a compiled model calls. It is empty by default and the emptiness is the
design: on by default would refuse working builds against every warehouse with
local functions the engine has never heard of. `explore query` never consults it.

With a non-empty allowlist, builds compile the requested selection and check
every selected SQL node before running `dbt build`, including on DuckDB. Billed
builds also check before handing compiled statements to the provider's estimator.
An unapproved function is a named refusal; compilation failure or missing
compiled SQL stops the guarded build instead of falling back to unchecked work.
Compilation results are cleared before the build so they cannot become build
evidence. An empty allowlist preserves the existing execution path.

This check covers the compiled SQL, not Jinja execution, hooks, or materialization
macros. dbt compilation and the subsequent build still execute repository code
and must run in the host's intended sandbox. The check does not freeze the
repository or guarantee that nondeterministic templates render identically twice.

### Opting into guarded statements

A host building an unfamiliar project can require the version 1
`guarded-subset` contract. Supply trusted configuration to the engine. A
repository under review must never choose its own policy or approvals.

```yaml
guards:
  guarded_subset: true
  approved_functions: [analytics.score]
```

With this switch on, an empty list approves no additional functions. Dex
accepts dialect builtins recognized by the parser. Other calls need an exact,
case-insensitive name, including any qualification. Approving `score` alone
does not authorize `analytics.score`. A builtin the parser cannot recognize
may need explicit approval. The switch defaults to false and leaves existing
allowlist-only builds unchanged. Neither setting affects `explore query`.

```python
from exmergo_dex_core import host
from exmergo_dex_core.adapters import adapter_declarations

report = host.guarded_execution_preflight(
    adapter_declarations("duckdb"), config=engine.config
)
policy = report.data()["statement_classification"]
if not (policy["covered"] and policy["enforced"]):
    raise RuntimeError("unattended builds disabled")
verdict = host.guarded_statement_verdict(
    "select sum(amount) from orders",
    node="model.shop.orders",
    dialect="duckdb",
    guarded_subset=True,
    approved_functions=set(engine.config.guards.approved_functions),
)
```

`transform preflight` reports the same contract and version. `requested`
reflects configuration, `covered` identifies connector support, and `enforced`
requires both. Without configuration the helper reports coverage only.
`forms` groups recognized constructs by reason. `limitations` lists what
the host must still account for. These fields are independent of spend controls.

| Connector | Examples refused even with approval |
| --- | --- |
| DuckDB | File and URL relations, external scans, `query` and `query_table` |
| BigQuery | `EXTERNAL_QUERY`, `ML.*` and `AI.*` |
| Snowflake | Stages, Cortex calls, `IDENTIFIER` and `TO_QUERY` |

Before estimating statements and before executing the build, Dex checks the
selected compiled SQL and pre/post hooks, including seed hooks. Each guard
compile uses a private target directory. Dex also checks SQL fixtures for unit
tests associated with selected models. It checks
run-start and run-end hooks across the project and packages regardless of
selection. Hooks must be static single queries. Dynamic rendering is refused.
External reads return `external_access`. The structural reasons above still
apply, including `dynamic_sql` and `stored_procedure_or_call`.

Catch `exmergo_dex_core.GuardedBuildError` on a guarded build. The CLI reports
`reason: guard` with `data.reason_code`, `data.node` and `data.hook` where
available. Build-level failures include `unsupported_connector`,
`compilation_failed`, `missing_compiled_sql` and `unreadable_hook`.
A refusal never falls back to unchecked execution.

Sandbox compilation as well as execution. Macros may issue statements during
compilation or materialization, templates can change between invocations,
and static SQL cannot reveal builtin shadowing, remote behavior inside
approved functions or the backing storage of views. Restrict credentials,
filesystem access and network access accordingly.

### Which door a warehouse refusal came through

A statement the warehouse itself refused reads `reason: execution_failure` on
every connector. BigQuery can refuse one at two doors, and they mean different
things for whatever the host does next, so the error envelope names the door in
`data.stage`:

| `data.stage` | what happened | what it means for a retry |
|---|---|---|
| `plan` | BigQuery would not plan it: the dry run, or the job insert, answered 400 | nothing ran and nothing was billed; the same statement is refused again until it changes |
| `run` | the job was created, ran, and failed at `job.result()` | it may have billed, and the failure can depend on the data or on resources rather than on the SQL |
| absent | the refusal was not the warehouse's, or came from a connector that cannot tell its doors apart | `reason` is the whole answer |

Branch on the field, not on the text. Before it existed the only difference
between the two was the request line google-api-core puts in front of a
job-insert error (`400 POST https://bigquery.googleapis.com/...`), which depends
on how a client library renders an HTTP error and on dex's trim of the server's
words, and neither is a contract. In process, the same value is
`WarehouseQueryError.stage`, a `StatementStage` importable from
`exmergo_dex_core`. A multi-statement `explore query` carries it per statement,
beside each entry's `reason`.

### Classifying a refusal caught in process

A host that calls `DexEngine` holds the exception rather than an envelope, and
needs the `reason` the CLI would have printed for it. `reason_for` is the
function every CLI error envelope is built through, so the two cannot disagree:

```python
from exmergo_dex_core import ConfirmationRequiredError, DexError
from exmergo_dex_core.host import Reason, reason_for

try:
    result = engine.build()
except ConfirmationRequiredError:
    ...  # not a refusal: the CLI answers `needs_confirmation`, with no `reason`
except DexError as exc:
    if reason_for(exc) is Reason.PREREQUISITE:
        ...  # run the named setup command, then retry
```

Catch `ConfirmationRequiredError` first. It is a `CostGuardError`, so
`reason_for` reads it as `guard`, but it asks for a confirmation rather than
refusing, and the CLI's envelope for it carries no `reason`.

Six refusals of the transform and semantic methods are importable from
`exmergo_dex_core` for a host that answers one of them differently:
`EditValidationError`, `DbtParseError`, `DevTargetError`, `DbtProjectError`,
`DbtRunError` and `BuildFailedError`. Catch any other refusal as `DexError`.
`BuildFailedError.result` is the failed build's `BuildResult`, with its spend and
evidence, and `DbtParseError.warnings` holds dbt's other messages.
`EditValidationError` needs the `sql` extra to import, as the methods that raise
it do to run. `PlanNotFoundError` from a call that passed no plan id means
nothing is pending; from a call that passed one, that no stored plan has that id.

`Reason` is the envelope's bucket. `RefusalReason`, above, is the narrower answer
`NotSelectOnlyError` carries about one statement, and a warehouse refusal's door
is `WarehouseQueryError.stage`. The full table loads wherever the `sql` extra is
installed, which every warehouse connector extra brings. Without it, a class
listed only in the table's second tier reads its nearest listed ancestor, so
`CostGuardError` reads `request` rather than `guard`.

## 6. Cost, on both outcomes

`cost` carries `estimate_quality` and `unit` alongside the magnitude:

| value | meaning |
|---|---|
| `exact` | BigQuery: a dry run is what the job will bill, and the command priced all of its work |
| `approximate` | a model of the run (Snowflake, Databricks, Redshift, Postgres, ClickHouse, Trino), or a floor: a total that leaves out work `cost.unpriced` names |
| `unknown` | pricing was attempted and produced no number, or only a floor of zero |
| absent | nothing was priced |

The last two are different states and a host that collapses them admits an
unpriced build believing it was priced.

The verdict answers for the whole command, not for each statement in it. A
cold dev target leaves some nodes without a dry run, and a `--verify` phase can
fail to price before the build writes what it reads. `cost.unpriced` then names
`build_nodes` or `verification` beside any Elementary code, and the quality
follows it on the ask, the refusal and the finished build alike, so `exact`
implies an empty `cost.unpriced`. Branch on the codes, never on the warning text
that also names them.

`spend` carries `settled` and `unknown_settlement` on success and on failure. dbt
runs a build's statements, and some adapters report no billing figure at all, so
a build that ran and billed something it cannot name reports
`unknown_settlement: true` rather than zero. Nothing is appended to the ledger
then, because there is no figure to append.

## Conformance vectors

```python
from exmergo_dex_core.host import conformance_vectors

for vector in conformance_vectors():
    vector["contract"]  # for example, guarded-subset
    vector["payload"]  # what a host will be handed
    vector["expect"]  # the verdict it should reach
```

The fixtures ship in the wheel beside the reader: a valid plan and the same plan
exported from a second checkout, tampered content, a repinned digest, a future
schema version, a delete; a declarative, executable, authority-bearing, unknown,
and filtered-metric classification; a complete, unresolved, ambiguous, and missing
grounding; one per build outcome; and a forged build document claiming
`validated` over a node whose status dex does not recognize. A vector a reader
must refuse says `"verifies": false` under `expect`, with the outcome its fields
actually support and the error a refusal carries. A grounding vector carries the
project it was grounded against in `payload.project`, as relative paths and their
content.

They are data rather than assertions, deliberately. The shape a host has to agree
with is the payload, and a shipped test would only tell it whether dex agrees with
dex. Run your own reader over them and check the verdict. The engine's own suite
replays every plan, classification and grounding vector, so one that stops
describing what the engine does fails before it reaches anybody. A build vector
records a dbt run that cannot be repeated offline, so the suite checks that it
says what it claims rather than recomputing it.

This complements, rather than replaces, the executable contract classes shipped
for the storage, project, and semantic seams. Those are for someone implementing a
protocol; these are for someone consuming a payload.

## Requiring values-free results

A host whose model may see no value read from a table runs every call in
values-free mode, and the place to require it is where the host builds the
engine, never the repository: `DexEngine(result_mode="values_free")` pins the
engine, so a call asking for `"full"` is refused and every method not reviewed for
the mode refuses before it opens anything. A host that drives the CLI instead sets
`DEX_RESULT_MODE=values_free` in the environment of every process it launches; no
flag turns it off. Assert on the result rather than trusting the setting:
`result.result_mode` on the library, `data.result_mode` on every envelope. In the
mode an error carries `data.code` (`.code` on a `ValuesFreeError`,
`.values_free_code` on any other refusal) in place of a warehouse's words, so a
host branches on the code.

The guarantee ships as an executable contract,
`exmergo_dex_core.values_free_conformance.ValuesFreeContract`, installed with the
`[values-free-conformance]` extra. Subclass it in your suite, override
`make_engine` if you build engines differently, and run it against the release you
pin. What the mode keeps, withholds and refuses, and the residual risks it does
not close, are in [`values-free-mode.md`](values-free-mode.md).

## Pinning the daily spend ceiling

A host that confirms spend on an agent's behalf, or lets an agent confirm inside
committed limits, pins the daily ceiling where it builds the engine:
`DexEngine(session_ceiling_cap=<magnitude>)`, or `DEX_SESSION_CEILING_CAP` in the
environment of every CLI process it launches. The ceiling in force is the lower
of the cap and the repository's `budget.session_ceiling`, so nothing the agent
writes to `.dex/config.yml`, no answer flag, and no constructor argument raises
spend above it. Assert on the result rather than trusting the setting:
`result.session_ceiling_cap` on the library, `data.session_ceiling_cap` on every
envelope, each carrying the value, the unit and the source. It holds where the
agent cannot reach the constructor or the environment; against a coding agent
with an unrestricted shell it needs the agent host's permissions as well, as
[`cost-controls.md`](cost-controls.md#what-it-protects-and-what-it-does-not)
sets out.

## What stays where it is

Every existing public method keeps its signature and its result shape, and
nothing here changes what an interactive user or an agent driving the command
contract sees, except that a warehouse refusal's error envelope gains
`data.stage`, which is additive. Every other new behavior is opt-in: no
`for_plan`, no coverage; the default dependency policy still installs; the
function allowlist is off until a project writes one.

The engine does not implement admission policy. It reports what a plan contains,
what it depends on, what the provider will enforce, and what a build established.
Deciding what to do with that is the host's job, and run identity, freshness
windows, and who is allowed to approve what are the host's to supply.

## Read two checkouts under one configuration

To compare two revisions of one project, such as the base and the head of a
proposed change, read both under one configuration: the same warehouse, source
allowlist and budget. Otherwise the comparison measures the configuration and not
the project.

```python
from exmergo_dex_core.config import load_config
from exmergo_dex_core.engine import DexEngine

config = load_config("/checkouts/base")
for checkout in ("/checkouts/base", "/checkouts/head"):
    with DexEngine.from_repo(
        checkout, config=config, config_root="/checkouts/base"
    ) as engine:
        print(
            checkout,
            engine.query("select count(*) as n from main.orders").data()["cells"],
        )
```

With `config=` given, `from_repo` reads nothing of the configuration from the
checkout: not its `.dex/config.yml`, so a head whose file does not parse still
opens. A relative path in the configuration (`duckdb.path`) resolves against
`config_root=`, so both checkouts above open the base's file. Without
`config_root=` it resolves against each checkout's own root. Everything else
the engine reads from a checkout is the checkout's: its dbt project, its `.dex/`
cache and its baselines. The CLI does the same with
`--repo-root /checkouts/head --config-root /checkouts/base`.

## Keep a baseline outside the repository

A host that stores baselines itself does not need to store a commit or a configuration
digest beside them: the baseline records both. Before treating a drift finding as
drift, read `data.baseline.configuration.status` on the result that carries it.
`different` means the allowlist, the target or the project settings changed, and
`differs` names the part. Treat `not_recorded` and `unchecked` as unknown, never as a
match. `data.baseline.revision.commit` names the project revision to compare against.
See [baseline provenance](command-contract.md#baseline-provenance).

## Check production from a host application

Keep the artifact directory from one completed production dbt invocation immutable.
Pass the directory containing its `manifest.json` as `artifacts` on every call.
A shared `target/` can be overwritten by a development run. Claim IDs stay the
same across deployments and the manifest can omit `target_name`. Compare each
returned relation against the deployment you expect, independently of the manifest.

Use a read-only warehouse identity. Include the production namespace and required
inputs in the connector's source allowlist. Setting `prod` alone does not grant
access. For example, a BigQuery host could bill one project and read another:

```yaml
connector: bigquery
bigquery:
  project: billing-project
  datasets: [analytics-project.production]
  location: US
```

For paid checks on billed connectors, have the operator commit a
`budget.ceiling` and settle the daily session limit before unattended execution.
BigQuery uses bytes. The example assumes confirmation is authorized within those
limits. Use a configured project checkout as the working directory.

```python
import json
from pathlib import Path

from exmergo_dex_core.engine import DexEngine
from exmergo_dex_core.verify_claims import Cadence, verify_claims

artifacts = Path("/runs/production/123/target")
expected = "analytics-project.production.stg_shipments"
claims = [
    c
    for c in verify_claims(json.loads((artifacts / "manifest.json").read_text()))
    if c.model == "stg_shipments"
]
if not claims:
    raise RuntimeError("Missing production claims")

for cadence in Cadence:
    engine = DexEngine.from_repo(".", result_mode="values_free", confirmed=True)
    for entry in engine.verify_codes(claims, cadence=cadence, artifacts=artifacts):
        if entry.status == "not_applicable":
            print(entry.claim, "nothing to judge", entry.reason)
        elif entry.status == "unchecked" or entry.relation != expected:
            raise RuntimeError((entry.claim, entry.reason, entry.relation))
        elif entry.status == "failed":
            raise RuntimeError((entry.claim, entry.findings))
```

`verify_codes` runs no dbt and closes its connection on return. Materialization
checks use metadata and free counts. Scheduled checks include paid aggregates.
An `unchecked` claim establishes no verdict. Inspect its reason, such as
`no_committed_budget` or `outside_allowlist`. A missing relation can itself
fail a claim. A null relation cannot establish production coverage. Check the
expected claim set separately if your deployment requires specific declarations.

For a full report, `maintain verify` uses the project's artifacts and reports
`data.model_relations`. It can run dbt and remains unavailable in values-free
mode. The CLI's `--target` remains development only.

Each finding in that report, and in a drift report, carries a
[`finding_id`](command-contract.md#finding-identity). Key a stored record on it to
recognise the finding on the next run, beside the project, connector and target
the run read.

A finding missing from `data.findings` is not always gone: look for its id in
`data.acknowledged` first. A person
[accepted it](command-contract.md#acknowledged-findings) in the committed
configuration, and it returns under the same id once its share moves. A scheduled
check whose only findings are acknowledged is `passed` with the reason
`acknowledged`, so a host can show it apart from a clean pass.

To publish one reviewable change per drift finding, call
`DexEngine.reconcile(findings=[finding_id])` for each. `answers` lists what each
plan answers, so do not publish the same edit again for a finding another plan
already names in it. For the findings `selection.shared_files` names, call it again
once the earlier plan is applied: a plan made for them before that conflicts
([Reconciling selected findings](command-contract.md#reconciling-selected-findings)).

### What the maintain calls start and read

A host that runs these calls on a project it did not write, in a process holding a
warehouse credential, can rely on this table. It describes a `DexEngine` built with
`config=` and `store=`. `tests/maintain/test_maintain_side_effects.py` holds it: each
call runs on a fixture project, once as a plain directory and once as a Git
repository, with process creation, environment reads and in-process Jinja rendering
recorded. A call marked as starting no process, or as reading no environment
variable, fails that test the day it starts to.

| Command | `DexEngine` method | Starts a process | Invokes dbt | Renders the project's Jinja | Reads from the project tree | Reads the environment |
| --- | --- | --- | --- | --- | --- | --- |
| `maintain check` | `check` | `git`, [read-only](#the-git-revision-stamp), only in a Git repository | No | No | `dbt_project.yml`, `profiles.yml`, the model SQL and YAML | `DBT_ENGINE_TARGET_PATH`, `DBT_TARGET_PATH`; for `git`, the whole environment |
| `maintain schema` | `schema_drift` | As `check` | No | No | As `check` | As `check` |
| `maintain volume` | `volume_drift` | As `check` | No | No | `dbt_project.yml` | None; for `git`, the whole environment |
| `maintain grain` | `grain_drift` | As `check` | No | No | As `check` | As `check` |
| `maintain shape` | `shape_drift` | As `check` | No | No | As `check` | As `check` |
| `maintain semantic` | `semantic_drift` | As `check` | No | No | As `check` | As `check` |
| `maintain snapshot` | `snapshot` | As `check` | No | No | As `check`, and the run records under the dbt target path (`dex_node_runs.json`) | As `check` |
| `maintain reconcile`, no finding pending | `reconcile` | No | No | No | Nothing outside the store | None |
| `maintain reconcile`, a finding pending | `reconcile` | No | No | No | As `check`, to plan the edit, which it stores | `DBT_ENGINE_TARGET_PATH`, `DBT_TARGET_PATH` |
| `maintain verify` | `verify` | `dbt parse` | Yes, on a throwaway copy of the project | Not in process; the dbt child does | The project, to copy it, including `profiles.yml` | `DBT_ENGINE_TARGET_PATH`, `DBT_TARGET_PATH`, `DBT_PROFILES_DIR`, and `PATH` (with `PATHEXT` on Windows) to find `dbt`; for the child, the whole environment |
| (the Dagster asset checks) | `verify_codes` | No | No | No | `dbt_project.yml`, the artifact directory's `manifest.json` and run records | `DBT_ENGINE_TARGET_PATH`, `DBT_TARGET_PATH` |
| `maintain coverage` | `coverage` | `dbt parse` | Yes, as `verify` | As `verify` | As `verify` | As `verify` |

"The store" is the `ExploreStore` the engine was given. With the default filesystem
store it is `.dex/` (`cache.json`, `snapshot.json`, `drift.json`), and every call
that reads a baseline or a report reads it there. A supplied store answers those reads
instead. The test uses the filesystem store.

No call resolves `env_var()` or any other Jinja in `profiles.yml` or the models in
process. Dex reads the model files to find `ref()`, `source()` and column names
without rendering them. A call that names `profiles.yml` above reads it as YAML. The
two target-path variables are read to find dbt's artifacts, as dbt 1.12 resolves
them.

"The whole environment" means the environment is copied to build a child's, and
only a call that starts a process copies it:

- for `git`, minus the `GIT_*` variables that would choose a different repository,
  with prompts and optional locks off (`git_env` in `maintain/commit_history.py`);
- for dbt, minus the credentials dbt never reads and the `DBT_*` settings that
  change what a parse means, since a shadow parse's verdict must not depend on the
  host (`_child_environ(isolated=True)` in `transform/build.py`).

#### The Git revision stamp

The drift detectors and `snapshot` record which revision of the project a result was
measured at. When the project is inside a Git repository, that takes four `git`
calls per stamp, each run with `-C <project>`: `rev-parse --verify --quiet`,
`rev-parse --show-toplevel`, `ls-files -z` and `diff --numstat -z`, with
`core.fsmonitor` and the index refresh off. None of them writes. `snapshot` stamps
twice. Outside a repository there is no call, and the stamp says
`not_a_repository`. A host that must start no process at all can run these calls on
an export of the project without its `.git`.

The table covers the calls with their defaults. `coverage(mutate=True)` also opens a
warehouse connection to refresh mutation scores, and `diagnose`, which is not in the
table, reads the history of `snapshot.json` with `git log` and `git show`.

### Check raw log freshness on every run

A source declared a raw log with a `freshness.max_lag` is stale when its latest complete
load started longer ago than that. The check reads the relation that records loads and
never the log, so it is cheap enough to run each time. `raw_log_claims` lists the claims,
apart from `verify_claims`, whose claims are on models:

```python
from exmergo_dex_core.verify_claims import Cadence, ClaimKind, raw_log_claims

manifest = json.loads((artifacts / "manifest.json").read_text())
claims = [c for c in raw_log_claims(manifest) if c.kind is ClaimKind.LOAD_FRESHNESS]
engine = DexEngine.from_repo(".", result_mode="values_free", confirmed=True)
entries = engine.verify_codes(claims, cadence=Cadence.SCHEDULED, artifacts=artifacts)
billed = engine.settled_spend()
```

`entry.model` is the log as `source.table`. A stale one is `failed` with
`raw_log_load_stale` and a `reason` of `older_than_limit`, `no_complete_load`, or
`load_ahead_of_clock`, where every complete load is recorded as starting after the
warehouse's clock. Its `counts` carry `complete_loads_ahead`, how many are,
`max_lag_seconds`, the declared limit, and, where a complete load started at or before
the clock, `lag_seconds`, the age of the latest such one. An
`unchecked` one was not measured and is not fresh. `settled_spend()` is what the last
`verify_codes` call billed, or `None` where it billed nothing. The other kind, `raw_log`,
holds the declaration to its columns and its key, and can scan the log.

### Range verification

A declared column range gives one scheduled `range` claim per column.
`DexEngine.verify_codes` reports `range_out_of_bounds` with counts only.
Changing a bound changes the claim ID. Consumers of the
[verification schema](orchestration.md#verify-schema-compatibility) should
tolerate new claim kinds and fields within version 2.
