**A failed `dex demo` removes only what it made and reports what it left.**
The outer rollback removed the whole `demo_project/` directory, including a
folder another process wrote inside it after the run claimed it, and a path it
could not remove was dropped silently, so the next run refused a
`demo_project/` still there without the error saying why. The rollback now
takes back exactly the files and folders the run made, newest first, leaves
anything else in place, and names every path left, stuck or foreign, in the
error the CLI returns, keeping the original error as the primary one.
