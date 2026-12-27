**A BigQuery budget equal to the quoted estimate is now one the statement runs in.**
The estimate is rounded up to a whole MiB, as BigQuery bills it; before, confirming a
statement over 10 MB with exactly the quoted bytes was refused. A command that prices
more work after a first statement now counts what that statement billed, so a small
second read is no longer refused inside a budget with room for it, and the budget it
asks for covers the whole re-run.
