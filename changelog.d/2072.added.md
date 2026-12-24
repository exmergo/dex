**`maintain snapshot --finding <finding_id>` and `--relation <name>` advance part of
the baseline and carry the rest forward.** After one repair is merged, the baseline can
accept it while every other finding is still reported. A table advances as a whole, so
`--finding` is refused when the same table holds drift you did not name, and `--relation`
accepts and lists all of it. `data.advance` names what advanced, what was carried forward
with its age, the findings accepted, and those the next check will still report. The
drift report keeps the findings left, and `maintain diagnose` places each table by its
own time. Also in Python: `DexEngine.snapshot(findings=[...], relations=[...])`.
