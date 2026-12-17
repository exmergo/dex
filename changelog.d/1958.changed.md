**`AGENTS.md` is an index, a sixth of its size.** An agent working in a checkout
loads `AGENTS.md` whole in every session, and it had grown to 315 KB, most of it
one table whose rows ran to 21 KB each. The table, the edits and declarations
payloads and the envelope in full now live in `references/command-reference.md`
(published as the Command reference page), word for word, and `AGENTS.md` keeps
the procedure, one line per subcommand, a short envelope section and the
guardrails, at 54 KB. A row of the reference is one line that starts with the
subcommand as the index spells it, so an agent reads the one row it needs with
a `grep`. `dex init` gains a row in both; it had none. An agent or a script
that read a command's detail out of `AGENTS.md` reads it from the reference
instead.
