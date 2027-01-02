Semantic commands now identify the file and parser location when an edit
contains invalid YAML. The CLI reports a request error and Python callers can
catch `EditValidationError`. A `models` section that is not a list is refused by
file and key. When that section or a metric with a non-text name occurs in an
existing file, semantic checks warn about the file instead of crashing while
planning a change elsewhere.
