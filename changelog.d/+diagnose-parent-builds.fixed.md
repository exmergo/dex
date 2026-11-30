**`maintain diagnose` checks when a parent seed was loaded and rules out view and ephemeral parents.**
A seed loaded after the model that reads it can now explain a failing test when
the seed was loaded first at the last passing run. A view or ephemeral parent
is reported as `ruled_out` with reason `parent_reads_live` from the manifest.
