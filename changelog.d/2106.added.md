**Transform plans estimate monthly Dagster+ credits.**

`data.orchestration.credits` counts model materializations for the next 30
days, excluding asset checks. Set `orchestration.dagster_credit_price_usd`
to include a cost estimate in USD. Consumers comparing stored plan output
should allow the new `credits` field when a schedule is available.
