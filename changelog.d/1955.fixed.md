**Dex refuses a partition window rewrite that would undo a Jinja trim.**
Preserving a newline after a SQL line comment could make a previously
commented-out predicate run even without a window. The plan now identifies
the trim so you can review the branch before rewriting it.
