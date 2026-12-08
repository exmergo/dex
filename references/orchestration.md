# Orchestration

Dex authors a dbt project and checks it, and an orchestrator runs it in
production. This document is where that layer is described for readers of the
repository. Dex never runs production.

So far this is configuration only: `dex config` validates and edits the block
below, and no command reads it yet. Authoring the orchestration project from
it, and reading the orchestrator's run history back, are still to come; until
then, setting `vendor: dagster` or a schedule changes what the skill wrappers
install and nothing else.

## The `orchestration:` block

`.dex/config.yml` says where a project's orchestration lives and what its
defaults are, under `orchestration:`. Every key is optional, and a repository
that writes none has orchestration off.

```yaml
orchestration:
  vendor: dagster
  path: orchestration
  default_schedule:
    cron: "0 5 * * *"
    tz: UTC
  deadline_lead: 2h
  scheduled_checks_cron: "0 3 * * *"
  instance:
    url: http://localhost:3000/graphql
    token_env: DAGSTER_CLOUD_API_TOKEN
  observation:
    enabled: true
    minimum_interval: 15m
```

| Key | Default | What it is |
|---|---|---|
| `vendor` | unset | The orchestrator. `dagster` is the one Dex drives, read case-insensitively. Unset is orchestration off, and the skill wrappers install the `[dagster]` extra only where it is `dagster`. |
| `path` | `orchestration` | The orchestration project's folder, relative to the repository. |
| `default_schedule` | `{cron: "0 5 * * *", tz: UTC}` | When a model runs that nothing declares a deadline or a lag for, and the zone a capture-lag trigger takes. |
| `deadline_lead` | `2h` | How long before a declared freshness deadline its build is triggered. |
| `scheduled_checks_cron` | `"0 3 * * *"` | When the checks tagged to run on a schedule, rather than on every build, run. |
| `instance` | `{url: null, token_env: null}` | The orchestrator's API, and the environment variable its token is read from. |
| `observation` | `{enabled: true, minimum_interval: 15m}` | Whether observed sources are probed, and no more often than how often. A day divided by the interval is the probes a day a plan prices. |

What each refuses, and why:

- **A cron is five fields:** minute, hour, day of month, month, day of week.
  Each field takes `*`, a number, a range, a list and a step over a range
  (`*/15`, `0-30/10`), and the month and weekday fields take their
  three-letter names. A macro (`@daily`), a sixth field and the extensions
  `L`, `W`, `#` and `?` are refused, because cron dialects disagree on them
  and a schedule has to mean one thing to Dex and the orchestrator alike. A
  refusal names the setting, the line and the field at fault.
- **A time zone is an IANA name**, read the way a declaration's deadline
  `timezone` is read: `Europe/Rome` loads, and `CET+1` does not.
- **A duration is the declarations' grammar**, a whole number and one of
  `s`, `m`, `h`, `d` or `w`, stored in the largest unit that divides it
  (`120m` is `2h`, and `config get` shows what was written beside it).
- **`deadline_lead` is under a day.** Dagster refuses a freshness window
  longer than the smallest interval between a deadline's ticks, which is a day
  for any daily or weekday deadline, and it refuses it when the code location
  loads in production. So `24h` (or `1d`) is refused here, and `23h` loads.
- **`path` stays inside the repository's own folders.** An absolute path,
  `..`, a backslash and a glob are refused, and so are the repository root
  (`.`) and anything under `.dex/` or `.git/`, in any case (`.GIT/hooks` is
  git's hooks folder on a case-insensitive filesystem). Where the folder
  exists, a symbolic link that leads out of the repository, to its root, or
  into `.dex/` or `.git/` is refused too.
- **`instance.url` is a plain API base:** http or https, naming a host, with
  no user, password, query string or fragment, since this file is committed.
- **`instance.token_env` is a name, not a token.** It names the environment
  variable the token is read from at run time, in upper case, digits and
  underscores. The setting's own name reads as a credential's, so it is the
  one setting the credential-name rule names as an exception: it is written,
  read and shown by `dex config` like any other. A value that is not a
  variable's name, or that reads as a key (a part of sixteen or more
  characters holding a digit, as an AWS access key id does), is refused as
  credential-like, and no refusal repeats it. Anything credential-like
  beneath the block is refused as it is anywhere else in the file.

The block holds no store. What dex runs inside an orchestrated run (its checks
and probes, which go through dex's cost gate) spends through the repository's
own store, the one `cache.backend` selects. In development, where an
orchestrator's default launcher runs every run as a process on one machine,
that puts it under the same cumulative ceiling as the agent session that
started it; a `dbt build` the orchestrator runs directly does not pass through
dex's gate and is not in its ledger. The store's `lock_scope` (`host` for the shipped
file-backed stores; see `references/storage.md`) says how far that holds, and
`connect test` reports it. Production has no session to bound: there the
per-command ceiling, which dex hands the warehouse with every statement it runs
in each worker, and a schedule priced on the plan bound the spend (a `dbt build`
the orchestrator runs directly is capped only by whatever its profile sets,
which may be nothing; `transform preflight` reports whether a cap binds). A `store` key here is reported as
having no effect.

An unknown key under `orchestration:` rides every envelope's `warnings` with
the key it was probably meant to be, as anywhere else in the file. `dex config
get|set|unset|validate` cover the block through the same in-place editor as
every other setting.

## Orchestration edits (`orchestration_yml`)

A change reaches the orchestration project the way any change reaches the dbt
project: as a plan edit, here of kind `orchestration_yml`, with the same
diffs, hash pinning, stale-file protection and portability.

- **Where.** A path is written from the repository root, so
  `orchestration/dex_schedule.yml` for the default `path`. The kind writes two
  shapes of file, both YAML: `dex_schedule.yml` at the orchestration project's
  root, and a `defs.yaml` under `src/<name>/defs/`, at any depth there. Any
  other path, any Python file, and a path that reaches its file through a
  symbolic link (or a Windows junction) are refused, and with
  `orchestration.vendor` unset the kind is refused, naming the setting.
- **What.** Each file is YAML whose documents are mappings. `dex_schedule.yml`
  is a generated declaration nothing renders, so a `{{` anywhere in it refuses
  the plan, naming the line.
- **Classify.** `transform classify` reads a component file (a mapping with a
  `type` and `attributes`) by allowlist, not by detection. A `type` other than
  `exmergo_dex_core.dagster.DexDbtProjectComponent` or
  `dagster_dbt.DbtProjectComponent` is `executable`, and so is a top-level
  `post_processing` or `template_vars_module`, and any template other than
  `{{ context.project_root }}` and, in `target`, `project` or `schedule`,
  `{{ env.NAME }}` where `NAME` matches `^DEX_[A-Z0-9_]+$` or
  `^DBT_[A-Z0-9_]+$` and has no credential-like part. The rule is
  `exmergo_dex_core.orchestration_templates`, the one the Dex component refuses
  to load by, so the two cannot disagree. The rest of the file is read as any
  YAML is: a hook inside it is still executable. A schedule file is
  `declarative`.
- **Apply.** `transform apply` and `apply --plan-file` write orchestration files
  under the orchestration project the applying checkout's configuration names,
  re-checked there. A file edited since planning is a conflict, and a conflict on
  either side of a plan that also edits the dbt project writes neither side.
