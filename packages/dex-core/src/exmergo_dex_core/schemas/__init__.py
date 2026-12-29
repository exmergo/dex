"""JSON schemas Dex publishes for the payloads it versions.

``explore-lineage.v2.json`` is the schema of ``explore lineage``'s ``data``
(#1765), open to added fields and codes; ``explore-lineage.v1.json`` is the
closed version 1, kept as released. :func:`exmergo_dex_core.explore.lineage.schema`
loads either.
``explore-shape.v1.json`` is the schema of ``explore shape``'s ``data`` (#2109), open
in the same way and loaded by :func:`exmergo_dex_core.explore.json_shape.schema`.
``dagster-diagnosis.v1.json`` is the schema of one ``dex_diagnosis`` entry the
Dagster diagnosis sensor writes (#1730), generated from
:class:`~exmergo_dex_core.maintain.diagnosis_codes.DiagnosisCodes` and loaded by
:func:`exmergo_dex_core.maintain.diagnosis_codes.schema`.
``dagster-observation.v1.json`` is the schema of one ``dex_observation`` entry
the Dagster source observation sensor writes (#1729), generated from
:class:`~exmergo_dex_core.orchestration_observe.ObservationCodes` and loaded by
:func:`exmergo_dex_core.orchestration_observe.schema`.
``dagster-verify.v2.json`` is the schema of one ``dex_verify`` entry a Dex verify
asset check writes (#1728), generated from
:class:`~exmergo_dex_core.maintain.verify_codes.VerifyCheckCodes` and loaded by
:func:`exmergo_dex_core.maintain.verify_codes.schema`. Files here
ship in the wheel as package data.
"""
