**An `orchestration:` block in `.dex/config.yml`.** It says where a project's
orchestration lives and the defaults a schedule is derived with: `vendor`
(`dagster`, or unset for orchestration off), `path` (default `orchestration`),
`default_schedule` (`{cron: "0 5 * * *", tz: UTC}`), `deadline_lead` (`2h`),
`scheduled_checks_cron` (`"0 3 * * *"`), `instance` (`{url, token_env}`) and
`observation` (`{enabled: true, minimum_interval: 15m}`). A cron is held to five
plain fields and refused naming the field at fault; a zone to an IANA name; a
duration to the declarations' grammar. `deadline_lead` is refused at 24h or more,
since Dagster refuses that window when the code location loads in production.
`path` must stay inside the repository's own folders, a symbolic link out of it
included. `instance.token_env` names an environment variable: it is the one
setting with a credential-like name that `dex config` writes and shows, and a
value that reads as a token is refused without being repeated. The block holds no
store, which the deployment selects; a `store` key is reported as having no
effect. `dex config get|set|unset|validate` cover the block like every other
setting. No command reads it yet. `references/orchestration.md` describes it.

Hardening on the way: a refused `semantic.cube.url` (and the new
`orchestration.instance.url`) no longer repeats the URL, so a password or a
query-string token written into one is not echoed; and a `DexConfig` validation
error no longer carries the values it refused.
