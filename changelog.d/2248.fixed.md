**Dex refuses to write over a symbolic link at `.dex/config.yml` or at a file a
plan edits.** `dex config set` replaced a linked config with a regular file, so
the shared file it pointed to was never updated, and `dex transform apply` wrote
to the model a link pointed at while reporting the link's own path. Both are now
refused with nothing written, and so are `dex config unset`, `dex init`,
`dex transform init` and a `--session-ceiling` answer where they would write a
linked config. Change the file the link points to, or put a regular file there.
Reading through a link still works, and so do deleting one, a linked `models/`
folder, and `dex init` where `CLAUDE.md` is a link to `AGENTS.md`.

The temporary file a config write goes through now has a name of its own. A link or
a file at `.dex/.config.yml.dex-edit` was written through, or removed; it is now
left alone.
