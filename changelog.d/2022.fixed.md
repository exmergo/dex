**Two gaps in the plan load check are closed.** A graph file whose asset had
`deps: false`, `deps: 0` or `deps: ""` read as an asset with no dependencies,
so a file the Dex component did not write could be compared as agreeing with
the project; a `deps` that is present and not a list now reads as an unreadable
graph file, and a missing `deps` or `deps: []` still reads as no dependencies.
And a load that ran past its cap after a `taskkill` that failed or timed out
reported the code location as stopped; the refusal now says the cleanup could
not be confirmed and processes the load started may still be running.
