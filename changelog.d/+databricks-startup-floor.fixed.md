**Databricks settles the warehouse startup floor.** The estimate added a
startup floor when the pinned warehouse was not running, but settlement booked
statement wall-clock time only, so the ledger read below what the command was
quoted. The cost gate now books the part of the floor that statement time did
not already carry. The idle time until auto-stop is still not modeled.
