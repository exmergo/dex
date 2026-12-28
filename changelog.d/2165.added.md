**`maintain shape` reports what moved inside a JSON column.** Declare a text or JSON
column with `meta.dex.payload: true`, on a source table or a model, and `maintain
snapshot` pins its paths, types and counts, never a value. `maintain shape`
(`DexEngine.shape_drift`) then reports `payload_path_added`, `payload_path_dropped`,
`payload_path_retyped` and `payload_path_presence_fell`, once per change, at the outermost
path. On a table that only grows, a field the added rows stopped holding is found too. A
column never pinned says so. `maintain snapshot --finding <id>` accepts one path and
leaves the rest outstanding. The payload of a source declared a raw log is watched with no
second statement. It runs on DuckDB and BigQuery, in values-free mode too; on BigQuery the
scan is priced first, `maintain check` offers it, and a snapshot carries pinned shapes
forward until it is confirmed.
