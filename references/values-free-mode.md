# Values-free mode

Some hosts need an agent to explore a warehouse (what exists, its shape, its
grain, how tables join, how many rows match a condition) without any value read
from a table reaching the model's context. The model provider may sit outside the
data boundary, or the findings may be posted somewhere more people can read than
can read the warehouse. Values-free mode is that guarantee, made by the engine
before the agent sees anything, rather than a filter a host applies afterwards. A
value the agent saw once can come back in its prose, and no code can tell which
words of a sentence are values, so filtering after the fact cannot give it.

The [PII policy](pii-policy.md) keeps personal data out of results by column.
This mode is broader and coarser: no cell value of any column, whatever it holds.

## Selecting it

The caller selects the mode, never the repository, and never the agent's SQL.

| Where | How | What it does |
|---|---|---|
| Library | `DexEngine(result_mode="values_free")` | pins the engine: every call runs in the mode, and a call asking for `result_mode="full"` is refused (`result_mode_pinned`) |
| Library | `engine.profile(..., result_mode="values_free")` | opts one call in on an engine built for full results |
| CLI | `--values-free` on any command | runs that command in the mode |
| CLI | `DEX_RESULT_MODE=values_free` in the environment | pins every command the process runs; there is no flag that turns it off |

`.dex/config.yml` cannot select the mode, in either direction. An agent may have
written that file, so a switch there would be a switch the agent controls. A
`result_mode` key in it is reported by `dex config validate` (kind
`caller_only_key`, not fatal) and rides every envelope as a warning, and
`dex config set result_mode ...` is refused. An unknown `DEX_RESULT_MODE` value
refuses every command (`reason: configuration`) rather than reading as full.

Every result produced in the mode says so: `data.result_mode` is
`"values_free"` on every CLI envelope the process prints, refusals and
`needs_confirmation` asks included, and `Result.result_mode` is
`ResultMode.VALUES_FREE` on every library result. A host asserts on it. Outside
the mode the key is absent, so a full-mode payload is unchanged.

## Which commands run

An allowlist, so a command added in a later release refuses until someone has
reviewed what it returns:

- `connect test`, `config get`, `config validate`
- `explore inventory`, `explore profile`, `explore relationships`, `explore map`,
  `explore diagram`, `explore lineage` (manifest identifiers, codes and counts:
  a population as its shape, never its rule or filter values, and a test by its
  name, column, severity and threshold setting names. Test arguments and
  threshold expressions stay out. Semantic model entities, dimensions
  and measures expose only names and type or aggregation codes. `--columns` and
  `--column` read compiled SQL and return column names, the paths read of a JSON
  column and reason codes: no literal, expression or parser message, and a key that
  reads as an identifier is `.*`)
- `explore query`, including several statements, `--sql-file` and `--across`
- `explore shape` (path names, types and counts; [What `shape` returns](#what-shape-returns))
- `explore semantic list` (it reads repository metadata, not the warehouse)
- `maintain coverage` (it reads a parsed dbt manifest and the configured native semantic layer's files: names and counts, a
  generic test named by the test it applies rather than by its node name, which
  can carry its arguments, and a parse error's message withheld; its last-run,
  strength and declarations sections carry statuses, scores, digests' verdicts,
  fact kinds and finding codes, never a population filter's values or a rule's
  prose; the columns singular tests read are named with their roles and test
  names, never an expression or a literal). `maintain coverage --mutate`
  refuses in the mode, since it runs `transform test --mutate`
- `maintain snapshot`, `maintain schema` and `maintain volume`: the drift
  baseline and the two free axes (names, types, nullability, counts and hashes;
  [Drift without values](#drift-without-values))
- `maintain shape` (path names, types and counts, as `explore shape`)

Everything else refuses before it opens a connection, with `reason: guard` and
`data.code: command_not_values_free`. That includes `explore cluster` (a small
cluster's centroid is one row's values), `explore semantic values` and
`explore semantic query` (their output is dimension values or group keys), every
`transform` and `semantic` command, every other `maintain` command (`check`,
`grain`, `semantic`, `reconcile`, `verify`, `incidents`, `diagnose`), `config set`
and `config unset`, and `demo`. On the library, every `DexEngine` method outside the reviewed set
raises `ValuesFreeError` with that code.

One library entry observes in the mode: `DexEngine.observe_codes`, which the
Dagster source observation sensor calls (`references/orchestration.md`). It runs
`orchestration observe` inside the same reduced scope; each statement still has
to pass the aggregate-only shape (counts and a sum of seconds after a bound,
never `MAX`), goes through the firewall and the cost gate, and returns
`ProbeReading` records of codes, counts and digests.

One library entry diagnoses in the mode: `DexEngine.diagnose_codes`, which the
Dagster diagnosis sensor calls (`references/orchestration.md`). It runs
`maintain diagnose` and the incident read inside it, which are admitted for the
length of that call only, through a scope no CLI path opens and that a thread
the call did not start is not inside. Its result is a type whose every string
field is an enum, a code or a manifest identifier (`dex.dagster.diagnosis`),
and a refusal is an exception carrying a code and no context. Its result
(`DiagnoseCodesResult`) is reduced by its type and is not a `Result`, so it
carries no `result_mode` marker: a host asserts the mode on every other result,
and on this one relies on the type. Every other rule
of the mode still holds inside the call, keyed off the engine's pinned mode:
what a profile writes to the cache, what the ledger records, what an error
says. `maintain diagnose` and `maintain incidents` stay refused on the CLI and
as `DexEngine.diagnose` and `DexEngine.incidents`.

## What `profile` keeps and withholds

Kept: row counts, `null_fraction`, `distinct_count` and `distinct_count_exact`,
`is_unique`, `data_type`, `nullable`, candidate keys, grain, composite keys,
`key_evidence`, `findings`, `rank_score`, PII category and confidence, temporal
granularity, span in days, period and gap counts, and every elision count.

Withheld: `min_value`, `max_value` and `value_domain` on every column, numeric
ones included, because a maximum salary is a salary. They are absent from each
column rather than null, named once per dataset in `withheld_fields`, and kept out
of `suppressed_fields`, whose meaning ("null on every column shown") they do not
share. A column the default summary showed only because it had a value domain is
not shown in the mode, so which columns appear does not depend on what the cache
held.

The free-text notes (`data_quality`, `notes`, `findings[].detail`) are dex's own
sentences and carry counts, fractions, column names and fixes, never a value. A
BigQuery batch the server refused while profiling is noted with BigQuery's
structured reason code rather than its message, in every mode, because notes are
cached and copied into `explore map`.

`map`, `relationships`, `inventory` and `diagram` never carried a value; in the
mode they are stamped, and any profile they scan on the way is cached without
values. `MapResult.cache`, the cache handed back to a library caller, is a copy
with every value withheld.

Under `--use-project`, `profile` and `map` report a source declared a raw log
(`raw_log`) as they do outside the mode, without the sentence saying why one could not
be read. It names columns, never the literals the declaration compares them with, and
gives the latest complete load as an age in seconds and a count.

A raw log [recognized by its column names](command-contract.md#recognized-raw-logs) is
reported in the mode too. What comes from a closed list is kept: its delete rule, kind,
payload format and order type. The stream's name, the paths of its record key and the
path it is ordered by are text of the ledger's rows, so they are left out and named in
`withheld_fields`, and a profile or a map in the mode caches the log without them.

## What `shape` returns

The same payload as outside the mode, because no field of it can carry a value: no
example, no minimum or maximum, no list of what a path holds. A path name is
structure, as a column name is.

A key is a value when the object holding it is a map, so those keys are withheld in
both modes and `data.withheld_fields` names them (`map_keys`). Two rules find a map: a
key that reads as an identifier is withheld wherever it appears, and an object with
more than `--map-keys` other distinct keys lists none of them.

What the rules do not claim: a small map keyed by words (usernames, product slugs) with
no more keys than the cap reads as an object with that many fields, and its keys are
listed. A host that knows its payloads hold such maps lowers `--map-keys`. To count the
keys of an object, the engine reads a bounded number of them into memory and drops them;
they reach no result, note, cache or ledger.

## What `query` accepts

Only a statement whose every output column is an aggregate over the rows it
reads, returning one row:

- One plain `SELECT`. No `UNION`, `INTERSECT` or `EXCEPT` (`set_operation`).
- No `GROUP BY` keyed by a column (`group_by_column`): group keys come back as
  cells. `GROUP BY ()` and a string constant are fine; `GROUP BY 1` names a column
  by position, and `GROUP BY ALL`, `ROLLUP`, `CUBE` and `GROUPING SETS` key on
  columns.
- No `DISTINCT` (`distinct_projection`), `LIMIT`, `OFFSET` or `FETCH`
  (`limit_offset`), `ORDER BY` (`order_by`), `QUALIFY` (`qualify`), or window
  function (`window_function`).
- Every output column contains at least one aggregate on the allowlist
  (`no_aggregate` otherwise). The allowlist is the firewall's measuring
  aggregates: `COUNT` (including `COUNT(DISTINCT ...)`), `COUNT_IF`/`COUNTIF`,
  the approximate distinct counts, `SUM`, `AVG`, the `STDDEV` and `VARIANCE`
  family, `CORR`, `COVAR_*`, `BOOL_AND`, `BOOL_OR`, `ENTROPY`, `KURTOSIS`,
  `SKEWNESS`, and ClickHouse's `uniq*` family with its `-If`, `-OrNull`,
  `-OrDefault` and `-Distinct` combinators. `FILTER (WHERE ...)` is allowed.
- Any other aggregate is refused (`aggregate_not_allowed`): `MIN`, `MAX`,
  `ANY_VALUE`, `ARG_MIN`/`ARG_MAX`, `MIN_BY`/`MAX_BY`, `MODE`, `FIRST`/`LAST`,
  `MEDIAN`, every quantile and percentile, `ARRAY_AGG`, `STRING_AGG`, `LISTAGG`,
  `LIST`, `APPROX_TOP_K`, `topK`, `groupArray`, and anything not yet reviewed.
- Outside its aggregates an output column may hold only numeric literals,
  arithmetic, comparisons and boolean logic, `CASE` whose branches obey the same
  rule, a cast to a numeric type, and `ROUND`, `ABS`, `COALESCE`, `NULLIF`,
  `GREATEST`, `LEAST`, `CEIL`, `FLOOR`, `SQRT`, `POWER`, `LN`, `LOG`, `EXP`,
  `SIGN`, `SAFE_DIVIDE`. A bare column is `bare_column` (so is `*`), a string,
  date or boolean literal is `literal_projection`, any other function is
  `function_not_allowed`.
- A scalar subquery in the select list must pass the same rule
  (`unaggregated_subquery`). Subqueries and CTEs in `FROM`, and everything in
  `WHERE`, `HAVING` and join conditions, are unrestricted: values flow into them,
  not out of them.

The rule reads only the parsed statement, so a refused shape opens no
connection, prices nothing and profiles nothing. The existing firewall and its
PII rule still apply on top of it.

What the warehouse returns is held to the same shape: a result with more than one
row (`multi_row_result`), a cell that is not a number or a boolean
(`non_numeric_result`; DuckDB's `AVG` over a timestamp is a timestamp), or a
result that would have been truncated to fit the payload budget
(`would_truncate`) is discarded, and the statement refused. Refuse, never
truncate: a host relies on a refusal being a refusal.

Several statements are judged one at a time, as always. A refused statement in a
batch has `status: refused`, its `code`, and no `cells`; its neighbors are
unaffected.

## Errors carry codes, not words

A warehouse's own error text can quote the value it failed on (`Could not convert
string 'abc' to INT32`, `invalid input syntax for type integer: "abc"`). In the
mode, an error reaching the caller carries its class (`reason`) and a stable code
(`data.code` on the envelope, `code` on a batch statement, `.code` or
`.values_free_code` on the exception):

| What failed | What the caller gets |
|---|---|
| A refusal of the mode's own rules | `ValuesFreeError`, `reason: guard`, the rule's code, the column or function it named |
| The warehouse refused a statement | `WarehouseQueryError` with its words replaced, its `reading` and `stage` kept, `reason: execution_failure`, `code: warehouse_refused` |
| An exception dex did not raise on purpose | `ValuesFreeError`, `reason: internal`, `code: unexpected_error`, no text of its own |
| Any other refusal dex wrote | unchanged words (they name objects, columns, numbers and fixes) and a code |

The replacement does not chain the original, so a traceback does not print the
words it exists to drop. A refusal a command catches and reports rather than
raises is held to the same rule: a join probe `explore relationships --verify`
or `explore map --verify` could not run names the edge and the exception type,
never the warehouse's message, in the notes and in the dataset's
`data_quality`. Outside the mode those words are kept with any value they quote
masked ([`pii-policy.md`](pii-policy.md#warehouse-error-text)). The query ledger records the code in place of the words
too. It still records each statement's SQL, which is the agent's own text.

## The cache

A profile written in the mode keeps no value: the entry is marked
`values_withheld`, and a caller outside the mode treats it as stale and scans
again, so it is never served as a complete profile. A full profile already in the
cache is served to a caller in the mode with its values projected away, and is
left exactly as it was for the next full caller. Relationship inference runs
before values are withheld, so the confidences it reports are the same in either
mode; only a later run that reuses a withheld entry infers without its ranges.

## Drift without values

`maintain shape` runs in the mode with the payload it has outside it: paths, JSON type
names and counts, as [`explore shape`](#what-shape-returns) returns, and the names of
the models and columns that read each path. The pinned shape and
the reading kept in the drift report hold nothing else.

`maintain snapshot`, `maintain schema` and `maintain volume` run in the mode on
the CLI and as `DexEngine.snapshot`, `DexEngine.schema_drift` and
`DexEngine.volume_drift`, with the same payload. On an engine built for full
results, `result_mode="values_free"` opts one call in, as `--values-free` does for
one command.

**The baseline.** One pinned in the mode holds no value read from a table,
whatever the explore cache or the baseline it replaces held. It keeps an allowlist
of each profile: names, types, nullability, row, byte and distinct counts, null
fractions, keys, grain, temporal counts and joins. Minimums, maximums, value
domains, PII flags and the profile's notes are left out, and the project layers
are names, paths and hashes. It is an ordinary baseline: outside the mode every
axis reads it, `maintain grain` included.

**One pinned outside the mode.** It is read with its values left out, never as it
is and never silently: `data.baseline.values` is `withheld` (`none` where the
stored baseline holds no value) and a warning says so. The stored baseline is not
rewritten. `maintain snapshot --project-only --values-free` rewrites it without
its values and keeps the warehouse side drift is measured against; it re-pins the
project's own files as they are now, so check `maintain schema` first for model
changes you have not reviewed.

**Advancing part of it.** `--finding` and `--relation` work in the mode. The parts
carried forward are stored without their values too, as with `--project-only`.

**What it was taken at.** `data.baseline.revision` and `data.baseline.configuration`
are reported in the mode as outside it: a commit, the paths of project files, a
digest of settings, and codes. None is read from a table.

**Types that spell values out.** An enum's type is its value domain: DuckDB
reports `ENUM('gold', 'silver')`, ClickHouse `Enum8('gold' = 1)`. In a value-free
baseline, and in every finding the mode reports, a type that quotes anything keeps
its leading name and becomes a digest, `ENUM(sha256:<16 hex>)`. A changed label is
still reported as `column_retyped`, and a run outside the mode compares the digest
too, so it reports no false change. The same rule digests a quoted time zone
(`DateTime('UTC')`). `explore profile` reports a column's type as the warehouse
spells it, in the mode as well.

**The findings.** Codes, relations, columns, severities, counts and types, as
outside the mode. A field that was not reviewed is left out of a finding's `data`
and named in `data.withheld_fields`: a semantic layer's own findings lose the
removal block and the remedy, which quote the layer's filters, and state the
published meaning of their code as `detail`. Notes and errors from a project
reader are replaced by a sentence saying they were withheld. A finding's
[`finding_id`](command-contract.md#finding-identity) is the same in the mode and
out of it; it is a digest of names, never of a value.
`data.acknowledged` is always empty in the mode: no finding of the schema or volume
axis can be [acknowledged](command-contract.md#acknowledged-findings), so the reason
a person wrote for one is never returned.

The findings are written to `.dex/drift.json` like any others, one axis at a time:
an axis an earlier run recorded and this one did not run is kept as it was.
`maintain reconcile`, outside the mode, reads them, and answers a finding with
`withheld_fields` with an advisory to run the axis again outside the mode rather
than with an edit.

## The conformance suite

The guarantee ships with an executable check, so a host can run it against the
release it pins:

```python
from exmergo_dex_core.values_free_conformance import ValuesFreeContract


class TestDexValuesFree(ValuesFreeContract):
    pass
```

Install `exmergo-dex-core[values-free-conformance]` (pytest and DuckDB). The suite
builds a small DuckDB warehouse whose every text, date, timestamp and numeric
value carries a distinctive sentinel, then asserts that no sentinel appears in
any result, envelope, refusal, warehouse error, cache entry the mode wrote, or
ledger row; that every accepted statement returns numbers and every refused one
its code and no cell; that neither mode's cache entries leak into the other; that
schema and volume drift is found against a baseline pinned in the mode and one
pinned outside it, with no sentinel in the baseline, the results or the drift
report; and that no result carries a field it has not reviewed (`KNOWN_FIELDS`), so a field a
later release adds fails the suite until someone decides it is safe. Override
`make_engine` to build the engine the way your host does.

## What it does not claim

These are residual risks the mode names rather than closes. A host bounds them
with a cost ceiling it pins itself (`DEX_SESSION_CEILING_CAP`; see
[`cost-controls.md`](cost-controls.md#a-host-set-cap-on-the-daily-ceiling)) and a
query count per run.

- **Membership probing.** `select count(*) from t where email = 'a@b.c'` returns a
  number, and enough such probes test guesses about values.
- **Small counts.** A count of one identifies a row.
- **A short list of guessable enum labels.** A type's digest can be tested against
  a guess at the whole list.
- **An aggregate over one row is that row's value.** `select avg(salary) from t
  where id = 42` is accepted and returns a salary.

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

### Metric limits

A metric's value is a value read from a table, so `maintain verify`, which holds a
metric to its declared limit, stays refused in this mode, and `verify_codes`
carries no metric claim. `explore semantic list` shows the declared limit itself,
which is repository text.

### Production verification

The reduced `DexEngine.verify_codes` API returns a constrained warehouse
identifier in `relation` for measured claims. Free text is withheld
(`invalid_identifier`). Unchecked and inapplicable claims carry null.
See [checking production](host-integration.md#check-production-from-a-host-application).

`verify_codes` also judges a declared raw log in the mode, with the claims
`raw_log_claims` lists: see
[checking raw log freshness](host-integration.md#check-raw-log-freshness-on-every-run).
