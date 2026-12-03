**An over-ceiling refusal on Snowflake names the idle tail when it sets the
price.** On a warehouse with a long `AUTO_SUSPEND` (600 seconds by default), a
command that resumes it is priced at the idle tail, so a small read such as a
first `maintain incidents` could be refused under a modest `budget.ceiling` with
nothing saying why the estimate was so large. Where the tail is most of the
estimate, the refusal now states the command's own work, what `AUTO_SUSPEND`
makes it bill, and the remedies `connect test` names: a 60-second
`AUTO_SUSPEND`, or `snowflake.suspend_after_command` with the `OPERATE` grant it
needs. It also says that the setting lowers the estimate only after a run whose
budget covers the tail has suspended the warehouse once. It applies to every
command that refuses through the shared cost handshake. The estimate and the
ceiling are unchanged.
