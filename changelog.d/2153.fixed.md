**A query refused before it runs no longer reports the previous statement's spend.**
On an engine kept open across calls, `settled_spend()` after a statement refused
for its values-free shape or for not being a `SELECT` returned what the statement
before it billed, so a caller adding `settled_spend()` to a total of its own
counted that statement twice. It now returns `None` for such a call, and a
statement that runs still reports its own spend.
