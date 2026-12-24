**ClickHouse startup messages list at most 64 table columns** (`spate-clickhouse`)

A startup message that lists a table's columns now names at most 64 and ends with a count of the rest, such as `and 36 more`. In previous versions it listed every column.

- **Undeclared columns:** `connect` logs one warning, `table columns are not in the declared insert columns and have no DEFAULT; the server will fill type-default values`, and its `columns` field lists the names and types. Previously it logged one line per column, `table column is not in the declared insert columns and has no DEFAULT; the server will fill type-default values`, with the fields `column` and `type`.
- **Replicas that disagree:** the error lists each replica's columns from the first one that differs, and gives that column's position: ``replicas disagree on the schema of `t` from column 200``. A replica that has none left reads `no more columns`. When the difference is past the 256 characters shown of a name or type, the error says so. Previously the error listed both schemas from the first column.

The checks themselves are the same: `connect` refuses the same tables as before.
