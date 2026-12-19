**A quoted mixed-case Snowflake source is priced from its own table.** The
generated tests' price and the probe price upper-cased every Snowflake
relation, so a source declared as `"DB"."RAW"."Orders"` was read as
`DB.RAW.ORDERS`: priced from that table where one exists, and
`relation_not_found` where none does. A quoted part now keeps its exact case
from the manifest through the probe's statement and the catalog read, and
only an unquoted part is upper-cased, as Snowflake itself resolves one. An
unquoted source is priced as before.
