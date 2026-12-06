**A free local connector no longer warns that there was no confirm handshake.**
On DuckDB, every command that would have asked for cost confirmation put a
`no confirm handshake` note at the top of `warnings`, even though nothing went
wrong and nothing was asked of the reader. Those commands still run without
asking; the envelope just no longer carries that note. A billed connector still
returns `needs_confirmation` when the handshake is required (#1520).
