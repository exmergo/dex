**`explore lineage` names the JSON path a column is read from.** Where a model reads a
payload by path, the edge says which: `json_path: $.customer.id`, spelled one way for
every dialect and followed through a parse in a CTE, an unnested list and a payload
passed on whole. `--column <source>.<table>.<column> --json-paths` lists each path that
is read, with every model and column that reads it, and says whether that is all of them.
A path built at run time is listed as unknown, never guessed. The Python API takes
`json_paths`.
