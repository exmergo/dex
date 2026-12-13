**`transform plan` refuses a code location that does not load, and compares
the graphs.** With `orchestration.vendor` set, a plan that derives the schedule
or edits the orchestration project runs `dg check defs` on a throwaway copy of
the tree the plan leaves (the dbt project, the code location and
`.dex/config.yml`, with every edit overlaid) before it is stored. A load that
fails refuses the plan with the Dex component's own reason, never Dagster's
stack trace; a failure in a team's own file names the file and line and
withholds its message. The load sends every client that honours the HTTP and
gRPC proxy variables to a closed loopback port (a redirection, not a network
sandbox), and runs with its own Dagster home, the `dg` beside the
interpreter, none of Dex's own process pins, and a 600-second cap. It runs no
`dbt deps`: it parses the packages `dbt_packages/` holds, and a declared
package that is not installed refuses the plan, naming `dex transform deps`.
The graph the component wrote is then compared with the derivation's, and each
disagreement is listed under `data.orchestration.graph_disagreements` as
codes and identifiers; a `downstream` entry reached through an edge one side
lacks refuses the plan. An ejected location, or the plain
`dagster_dbt.DbtProjectComponent`, is loaded and its comparison reported
`not_checked`. Without the `[dagster]` extra the plan is refused, naming it;
`--no-parse` stores the plan without the load or the comparison, and says so.
