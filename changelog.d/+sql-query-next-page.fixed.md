When `moneybin sql query` stops at its row cap, it now says how to read the next page (`ORDER BY` a unique column, then `OFFSET`) instead of naming a `--limit` option it does not have.
