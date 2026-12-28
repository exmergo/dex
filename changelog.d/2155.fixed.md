**Maintain drift reports respect qualified relations.** A change to a table
no longer attributes impact to the readers of a same-named table in another
schema where the source declares its schema. A snapshot with a current dbt
manifest also distinguishes a built model from a same-named source and uses
fully qualified relation names where available. Refresh the snapshot after
upgrading to record those identities; older and uncompiled baselines retain
the name-only fallback where no relation or source schema is known.
