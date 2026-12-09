"""JSON schemas Dex publishes for the payloads it versions.

``explore-lineage.v1.json`` is the schema of ``explore lineage``'s ``data``
(#1765); :func:`exmergo_dex_core.explore.lineage.schema` loads it.
``dagster-diagnosis.v1.json`` is the schema of one ``dex_diagnosis`` entry the
Dagster diagnosis sensor writes (#1730), generated from
:class:`~exmergo_dex_core.maintain.diagnosis_codes.DiagnosisCodes` and loaded by
:func:`exmergo_dex_core.maintain.diagnosis_codes.schema`. Files here
ship in the wheel as package data.
"""
