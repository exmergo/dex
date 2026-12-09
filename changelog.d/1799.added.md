**MotherDuck is read live, priced and inside the budget.** Under
`connector: motherduck`, `explore profile`, `explore query`, `explore map`,
`explore relationships --verify` and the scanning half of `maintain` now run on
MotherDuck itself instead of refusing. Each returns `needs_confirmation` with an
estimate in compute-seconds priced from the tables' storage bytes, charges every
statement against the confirmed budget before it runs, interrupts it on
MotherDuck when the budget runs out, and settles what it ran for in the spend
ledger with a dollar translation. On a wall-clock instance the cooldown after
the last statement is quoted once per command and settled as a line of its own.
The catalog stays free, and `connect test` reports `live_reads: priced`.
