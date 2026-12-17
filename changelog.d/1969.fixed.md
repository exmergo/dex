**An `orchestration_yml` edit no longer writes into a folder spelled in
another case on macOS.** On a disk that ignores case, a plan writing
`src/x/defs/Y/defs.yaml` where `src/x/defs/y/` exists was admitted on macOS
and wrote into `y/`, because the path check compared the spelling
`resolve()` returned, which macOS leaves as requested. Each part of the path
that already exists, the orchestration root and the file included, is now
held to its folder's own listing, so plan and apply refuse it on macOS as they
already did on Windows. A name that differs from the one on disk only in its
Unicode normalisation (a composed accent against a decomposed one), which
macOS also reads as the same name, is refused the same way, and so is a folder
on the way that exists and cannot be listed. On a disk that keeps case apart,
as Linux does by default, `Y` beside `y` is still a folder of its own and
plans.

If `orchestration.path` in `.dex/config.yml` is spelled otherwise than its
folder on a Mac (`orchestration` for an `Orchestration/` folder), orchestration
plans and applies now refuse it, and `maintain diagnose` no longer reads the
schedule through it: spell `orchestration.path` as the folder is listed.
