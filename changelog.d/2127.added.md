**`explore shape` reads the structure of a JSON column: every path, its types and
how many rows hold it, with no value.** Point it at a text or JSON column
(`dex explore shape raw_events --column payload`, or `engine.shape(...)`). It counts
every row, so a field that one row in a thousand carries is in the answer; reports a
path that holds two types with the rows of each; counts null, blank and unparseable
rows apart; and says when a string reads as a number, a date or a UUID. An object used
as a map is reported with its keys counted and withheld. It runs on DuckDB and
BigQuery, in values-free mode too, under the published schema `dex.explore.shape`.
