Saving a report that names a missing column through a table alias or in `USING (...)` now returns `sql_unknown_column`, as `sql_query` does, instead of `sql_unknown_table`.
