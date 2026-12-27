**`explore lineage` attached a unit test to the wrong model when the test's
given inputs came from another model.** A unit test's `depends_on` lists the
models its inputs read beside the model it tests, and dex took the first model
in that list. The test now attaches to the model the test itself names, so the
model that has the unit test shows it and the models it reads do not.
