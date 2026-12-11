**`transform plan` derives `dex_schedule.yml` from the declarations.** With
`orchestration.vendor` set, a plan that edits the dbt project derives the
schedule from the project as the plan leaves it and writes it in the same plan,
as an `orchestration_yml` edit. A freshness deadline becomes an `on_cron`
trigger at the deadline less `orchestration.deadline_lead`, in the deadline's
zone, with a `materialized_by` policy; its days shift when the lead crosses
midnight, and its `lower_bound_delta` takes the zone's largest shift where the
clocks change within the lead on any applicable day of the coming year. A
capture lag becomes a regular cadence whose largest gap, plus the new
`orchestration.lag_margin` (default `2h`, under a day), is at most the lag,
with a `materialized_within` policy and the `margin` it leaves, and a warning
naming the model where no cadence meets it. A business lag warns at the lag
and has no trigger of its own: it runs `downstream` of a triggered model, else
on the default schedule. An undeclared model runs
`downstream` of a triggered model below it, else on
`orchestration.default_schedule`. A source with a `loaded_at_field` is
observed, its probe rung chosen from the connector's catalog metadata
(BigQuery's partitioning and clustering) and never cheaper than it shows. A
model with several freshness declarations carries one policy and lists the
rest under `not_carried`. An entry Dagster would refuse, such as a lead near
24h on a daily deadline in a zone with DST, refuses the plan naming the model.
An entry edited by hand stands, byte for byte, and is reported under
`data.orchestration.divergences`; a file the schedule reader refuses is never
overwritten.
