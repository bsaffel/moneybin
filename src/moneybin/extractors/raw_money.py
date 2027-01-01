"""The raw tables' money type, for checks that run without a database."""

import polars as pl

# `import files --check` can run with no database, so it needs this to refuse an
# amount the raw tables cannot hold. Loads read their types from the table instead.
RAW_MONEY = pl.Decimal(precision=18, scale=2)
