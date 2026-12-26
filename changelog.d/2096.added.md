**`explore lineage --compare <selector> <selector>` shows where the lineage of
two nodes is the same and where it parts.** Each node of the payload is marked
`both`, `first` or `second`, by which of the two reads it, and `data.comparison`
counts each group. `--feeds` compares what each feeds instead. The Python API
takes `compare` and `feeds`.
