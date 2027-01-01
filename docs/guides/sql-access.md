<!-- Last reviewed: 2026-12-29 -->
# Direct SQL access

MoneyBin stores your finances in an encrypted DuckDB file. Any DuckDB client that supplies the encryption key on `ATTACH` reads that file with ordinary SQL, with no MoneyBin process in the path.

This guide covers which schemas to read, which tools to use, and how to attach the file from a non-MoneyBin client. It also covers the patterns that hold up across releases.

[`docs/reference/data-model.md`](../reference/data-model.md) is the schema reference: table grains, column types, sign conventions, join recipes, and the canonical queries that demonstrate them.

## The read surface

Read `core.*` and `reports.*`. They are the stable consumer surfaces.

| Schema | Purpose | Read from your SQL? |
|---|---|---|
| `core.*` | Canonical analytical tables: `fct_*`, `dim_*`, `bridge_*`. | **Yes.** |
| `reports.*` | Curated presentation views, one per CLI/MCP report. | **Yes.** |
| `app.*` | User state: notes, tags, splits, categorizations, budgets, account settings. | Yes for reads. **Writes go through MoneyBin commands or the MCP write tools, not raw SQL.** |
| `meta.*` | Cross-source provenance and SQLMesh freshness. | Yes, for lineage debugging. |
| `seeds.*` | Reference data shipped with MoneyBin (categories). | Yes, but you usually want `core.dim_categories` instead. |
| `prep.*` | Internal staging views. | **No.** Column shapes change without notice. |
| `raw.*` | Untouched per-source loader output. | Internal. Read only when you specifically need to inspect what an importer produced. |

Three terms recur on this page:

- **MCP** is how AI apps call MoneyBin. `sql_query` is an MCP tool; `moneybin sql query` is its CLI twin. See the [MCP server guide](mcp-server.md).
- **SQLMesh** is the tool that builds the staging views and canonical tables.
- **CRITICAL** is the sensitivity tier for account and routing numbers, and for fields that can carry one. See [Sensitivity tiers](threat-model.md#sensitivity-tiers).

`app.*` is readable as a debugging aid. Every consumer-relevant column already surfaces in `core`:

- **`core.fct_transactions`** carries notes, tags, and splits as nested `LIST(STRUCT(...))` columns.
- **`core.dim_accounts`** has account settings joined in.

Reach down into `app.*` only when you need raw history that the dim/fact resolution discards.

[`docs/guides/data-pipeline.md`](data-pipeline.md) explains how rows reach `core.*`, and what is read-only versus write-restricted.

### Which path reaches which schema

- **`db query`, `db shell`, `db ui`, and external clients** reach every schema in the table. They have no schema restriction of their own; DuckDB's own permissions are the only gate.
- **The agent-safe paths, `sql_query` and `moneybin sql query`,** admit five of the seven: `core`, `app`, `reports`, `raw`, and `prep`. `meta` and `seeds` are refused.

On the agent-safe paths, 70 columns across 36 tables in `raw` and `prep` carry an explicit CRITICAL declaration and are masked. Every other column there is returned as stored. See [`sql_query` rules](#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli) below.

## Choose a query path

Use `moneybin sql query` for privacy-safe reads, `db query` for raw one-shot output, and `db shell` or `db ui` to explore. All four attach the database under the alias **`moneybin`** and pre-issue `USE moneybin;`. Schema-qualified names such as `core.fct_transactions` and `reports.spending_trend` work in every path without any extra setup.

DBeaver, your own Python `duckdb` client, and anything else that speaks DuckDB can read the file too. They require the encryption key; see [Connect an external client](#connect-an-external-client).

`db query`, `db shell`, and `db ui` require the DuckDB CLI binary on `PATH`. Install version 2.0.1 or newer from [duckdb.org/docs/installation](https://duckdb.org/docs/installation/). If the CLI is missing or too old, the command says so. `sql query` does not need it.

All four read the encryption key from the OS keychain, or from an environment variable where there is no keychain. Details are in [`database-security.md`](database-security.md).

### `moneybin sql query "<sql>"` — privacy-safe SQL from the CLI

This is the CLI twin of the MCP `sql_query` tool, and the agent-mediated counterpart to `db query` below. Both twins call the same `execute_sql_query` primitive. They share the read-only gate, the five-schema restriction, and the hiding of account and routing numbers.

```bash
moneybin sql query "SELECT year_month, total_spend
                    FROM reports.spending_trend
                    WHERE category = 'Food & Drink'
                    ORDER BY year_month DESC LIMIT 12"
```

Two flags govern the output:

- **`-o, --output {text,json}`** selects the format. There are two formats rather than `db query`'s five, because results go through the same envelope as MCP tools.
- **`--json-fields`** projects a subset of columns, given as a comma-separated list such as `year_month,total_spend`. It applies only with `--output json`.

The generated flag reference is [`docs/reference/cli/sql.md`](../reference/cli/sql.md). Allowed statements, blocked functions, multi-statement handling, and masking are in [`sql_query` rules](#sql_query-rules-mcp-tool-and-moneybin-sql-query-cli) below.

### `moneybin db query "<sql>"` — one-shot from the CLI

`db query` takes the SQL as one positional argument and hands it to the DuckDB CLI's `-c` flag. The formatted result goes to stdout. Informational messages and the unmasked-access warning go to stderr, so a pipe carries rows only.

`-o, --output` selects the format. `text` is DuckDB's boxed ASCII and the default. The five names and every other flag are in [`docs/reference/cli/db.md`](../reference/cli/db.md), generated from the command itself.

#### JSON shape

`--output json` emits a top-level **array of objects**, one object per row, keyed by column name verbatim. The formatter is DuckDB CLI's native `-json`:

```console
$ uv run moneybin db query "SELECT year_month, total_spend FROM reports.spending_trend WHERE category = 'Food & Drink' ORDER BY year_month DESC LIMIT 12" --output json
! Direct DB access - no privacy middleware applies.
   Account numbers and sensitive fields are NOT masked here.
   For agent-mediated access with privacy enforcement, use:
     moneybin sql query "<your SQL>"
[{"year_month":"2025-12","total_spend":"967.39"},
{"year_month":"2025-11","total_spend":"991.80"},
{"year_month":"2025-10","total_spend":"1058.10"},
{"year_month":"2025-09","total_spend":"1140.32"},
{"year_month":"2025-08","total_spend":"940.29"},
{"year_month":"2025-07","total_spend":"670.95"},
{"year_month":"2025-06","total_spend":"885.48"},
{"year_month":"2025-05","total_spend":"800.06"},
{"year_month":"2025-04","total_spend":"1154.29"},
{"year_month":"2025-03","total_spend":"814.71"},
{"year_month":"2025-02","total_spend":"1390.84"},
{"year_month":"2025-01","total_spend":"876.71"}]
```

The `uv run` prefix in this page's transcripts applies when you run MoneyBin from a source checkout.

How values serialize:

- **Money is a string.** MoneyBin's money type is `DECIMAL(18,2)` on every amount, and `DECIMAL` columns serialize as JSON **strings**, not numbers. `jq` consumers need `tonumber` before arithmetic on a money column.
- **Why a string.** DuckDB's `-json` formatter preserves exact decimal precision rather than risk a double-precision float rounding a cent away.
- **Other numbers.** Plain `INTEGER`/`DOUBLE` columns serialize as ordinary JSON numbers.
- **Dates** serialize as `"2026-04-15"`.
- **Timestamps** serialize space-separated, not `T`-separated: `"2026-04-15 10:23:00"`, not ISO 8601's `"2026-04-15T10:23:00"`.
- **`NULL`** serializes as JSON `null` with the key still present.

This is **not** the envelope that MoneyBin's higher-level CLI commands and MCP tools return. Those return `{"status", "summary", "data", "actions"}`; `db query --output json` is raw rows. For envelope parity with MCP, use the higher-level read commands listed in [`cli-reference.md`](cli-reference.md).

#### Large results

The whole result is buffered before any byte hits stdout. A large result set allocates memory on both DuckDB's side and yours. For big extracts, add an explicit `LIMIT` or stream via `COPY ... TO '/tmp/out.parquet'` from `db shell`. The Parquet file is unencrypted: write it to a private folder and delete it when done.

#### No parameter binding

`db query` has no parameter binding: no `--param` flag and no stdin JSON input. The SQL is a single positional string, forwarded to DuckDB's `-c` flag.

> [!WARNING]
> **Do not interpolate untrusted values into the SQL string from the shell**.
> This is a SQL-injection footgun if `$id` came from a user, a file, or an LLM: `moneybin db query "SELECT ... WHERE id = '$id'"`.

For read queries that take values, such as those in agent loops, use one of these instead:

- **Attach from Python** and use `conn.execute(sql, [params])` directly. An external `ATTACH` from Python is the one surface that binds `?` placeholders.
- **`moneybin sql query` or the MCP `sql_query` tool.** They bind nothing either; each takes one query string. Their read-only parser blocks the dangerous shapes, which limits what an interpolated value can do.

#### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success |
| `1` | Runtime failure: SQL syntax error, missing table, lock contention exhausted, locked database |
| `2` | Usage error: missing flag value |

On runtime failure DuckDB's own error message goes to stderr and nothing is written to stdout. This command has no JSON error envelope. To detect failure in a script, check the exit code; do not parse stdout.

### `moneybin db shell` — interactive DuckDB shell

Use the shell for exploration, schema browsing, and ad-hoc SELECTs. It opens the system DuckDB CLI with the encrypted database pre-attached as `moneybin`:

```bash
moneybin db shell
```

`USE moneybin;` is already issued. `.tables`, `.schema`, `.help`, and `.quit` all work.

### `moneybin db ui` — DuckDB Web UI in the browser

Use the web UI for visual exploration, with a query editor and tabular results that copy-paste cleanly:

```bash
moneybin db ui
```

It is the same DuckDB CLI, launched with the `-ui` flag. Press Ctrl+C to stop the local server.

The shell and the web UI attach the database read-write. A write you run is saved, and other `moneybin` commands cannot open the database until you close the session. [Day-to-day operational commands](database-security.md#day-to-day-operational-commands) has the details.

## Connect an external client

Attach the encrypted file read-only from your own tool. You need the encryption key, the database path, and a compatible DuckDB version.

### Get the encryption key

Print the 64-character hex key to **stdout**:

```bash
moneybin db key show
```

The same command writes a security warning to stderr. That is intentional and unconditional. In a script, capture stdout only: `KEY=$(moneybin db key show -q)`.

> [!WARNING]
> Treat the key with the same care as a password manager export. Anyone with the key and the file has full access to your data.

### Get the database path

`moneybin db info` prints the path on its `Database:` line. A typical install puts the file at `~/.moneybin/profiles/default/moneybin.duckdb`. The general form is `<base>/profiles/<profile>/moneybin.duckdb`, where `<base>` is the first of these that applies:

1. `--home` or `$MONEYBIN_HOME`, if either is given.
2. In development mode, `<repo-root>/.moneybin` inside a MoneyBin checkout or `<cwd>/.moneybin` outside one.
3. In a MoneyBin repo checkout, `<cwd>/.moneybin`.
4. The default, `~/.moneybin`.

See [`database-security.md`](database-security.md) for the full resolution order.

### DuckDB version compatibility

MoneyBin currently bundles **DuckDB 2.0.1** and requires `duckdb>=2.0.1`. Use the same version or a newer one. This covers the DuckDB CLI, the Python package, and the driver inside a tool such as DBeaver.

An older client cannot open a database that 2.0.1 created, even from the same 2.0 series. Its error names storage numbers instead of the version to install:

| Client | Error on `ATTACH` |
|---|---|
| 2.0.0 | `cannot initialize database with storage version 68 - which is lower than what the database itself uses (69)` |
| 1.5.5 | `Trying to read a database file with version number 999, but we can only read versions between 64 and 68` |

Update the client to fix either one. Until then, `moneybin sql query` reads the same data with no client at all.

`moneybin db info` prints the DuckDB version *currently running*, from `SELECT version()`. Match your external client against that number.

It is not a record of what wrote the file, because DuckDB persists no writer-version metadata. After a MoneyBin upgrade, `db info` reports the new runtime even for a file last written by an older release.

### DuckDB CLI

1. Print the key and copy it, then open DuckDB:

    ```bash
    moneybin db key show
    duckdb
    ```

2. Attach the file and query it, with your key in place of `<paste-key-here>`:

    ```sql
    ATTACH '/Users/you/.moneybin/profiles/default/moneybin.duckdb'
        AS moneybin (TYPE DUCKDB, ENCRYPTION_KEY '<paste-key-here>', READ_ONLY);
    USE moneybin;
    SELECT COUNT(*) FROM core.fct_transactions;
    ```

What each option does:

- **`TYPE DUCKDB`** is required for encrypted attaches.
- **`ENCRYPTION_KEY`** takes the hex string MoneyBin generated.
- **`READ_ONLY`** blocks any accidental write from your session. See [Read-only invariant](#read-only-invariant) below.

### Python

Open an in-memory `connect()` first, then `ATTACH` the encrypted file. DuckDB's Python bindings don't accept the key as a `connect()` config option.

This runs as a script or as one notebook cell. It needs `pip install "duckdb>=2.0.1" pandas`, and your own database path in `DB`:

```python
import duckdb
import subprocess

KEY = subprocess.run(
    ["moneybin", "db", "key", "show", "-q"],
    capture_output=True,
    text=True,
    check=True,
).stdout.strip()
DB = "/Users/you/.moneybin/profiles/default/moneybin.duckdb"

conn = duckdb.connect()  # in-memory connection
conn.execute(
    f"ATTACH '{DB}' AS moneybin (TYPE DUCKDB, ENCRYPTION_KEY '{KEY}', READ_ONLY)"
)
conn.execute("USE moneybin")

df = conn.sql(
    """
    SELECT year_month, currency_code, total_spend
    FROM reports.spending_trend
    WHERE category = ?
    ORDER BY year_month DESC
    """,
    params=["Food & Drink"],
).df()
conn.close()  # an open connection blocks MoneyBin's writes
```

Once attached, `conn.execute(sql, [params])` supports proper `?` placeholder binding. Use it for any value that didn't come from your own source code.

### DBeaver

DuckDB's JDBC driver, which DBeaver uses, refuses the key as a connection property. Connect to an empty in-memory database and attach the encrypted file from there:

1. Install the DuckDB driver, version 2.0.1 or newer, from DBeaver's driver manager (or [duckdb.org/docs/clients/dbeaver](https://duckdb.org/docs/clients/dbeaver)).
2. Create a DuckDB connection with `:memory:` as the path. Its JDBC URL is `jdbc:duckdb::memory:`.
3. Open one SQL editor and run the [`ATTACH` and `USE` statements](#duckdb-cli) there, with your own path and key. Keep `READ_ONLY`.
4. Run your queries in that same editor. Another connection starts empty and needs its own `ATTACH`.

### Match a report's numbers

A `reports.*` view holds every row the report can draw on. The matching `moneybin reports` command runs its own SQL over that view, so the two can differ.

`reports spending-trend` shows only the last 12 calendar months unless you pass `--from-month` and `--to-month`. On the demo profile, whose data ends in December 2025, the command run in December 2026 returns no rows. The view returns 288, from 2023-01 to 2025-12.

To see what a report adds, print its SQL:

```bash
moneybin reports explain core:spending_trend
```

The `SQL:` block shows the view it reads and the filters and ordering around it. Copy it into your tool and replace each `?` with a quoted value. For this report, those are the first and last dates, such as `'2025-01-01'` and `'2025-12-31'`.

### Other tools (Datasette, Metabase, etc.)

Tools that don't speak encrypted-DuckDB natively need an unencrypted source. The portable pattern is to export the views you want into Parquet from `db shell`:

```sql
COPY (SELECT * FROM reports.cash_flow) TO '/tmp/cash_flow.parquet';
```

Then point the downstream tool at the Parquet file. That file is unencrypted: write it to a private folder and delete it when done.

**Never share the live encrypted file.** Its protection is the encryption key, and you'd have to ship that alongside.

## Where errors appear, by path

Each path reports errors in its own place. Of the CLI paths below, only `sql query --output json` returns a JSON error envelope.

| Path | Where the error appears | Exit code |
|---|---|---|
| `sql query` | JSON envelope on stdout with `--output json`; otherwise a `×`-prefixed message on stderr | `1` either way |
| `db query` | DuckDB error to stderr, plus what to update if the DuckDB CLI is too old; no JSON envelope | `1` |
| `db shell` / `db ui` | DuckDB error printed inline in the shell | Subprocess exit `1` on hard failure |
| External `duckdb` Python | Raises `duckdb.Error` or a subclass | — |
| MCP `sql_query` | Response envelope | — |

**`sql query`.** Rejected, unparseable, out-of-scope, unknown-table, and failed queries all raise a classified error (`error_codes.SQL_*`). The JSON form is a structured error envelope.

**External `duckdb` Python.** Specific subclasses include `duckdb.IOException`, `duckdb.InvalidInputException`, `duckdb.CatalogException`, and `duckdb.BinderException`. A wrong `ENCRYPTION_KEY` raises `InvalidInputException` with `Wrong encryption key used to open the database file`.

**MCP `sql_query`.** Errors use the standard response envelope with `status: "error"` and `error: {code, message, hint?}`. Validation rejections (writes, file access, URL literals) return `status: "ok"` with `data.error` set. The tool itself succeeded; the query was just not allowed.

## Lock contention and retry

A read that lands while MoneyBin is writing hits a lock. Some paths retry for you; on the others, wait a few seconds and retry.

DuckDB is single-writer, multi-reader. Read-only connections coexist with each other. They coexist with a MoneyBin writer only between its write operations. Whether a blocked read retries depends on the path:

| Path | Retries on a lock? |
|---|---|
| `db query`, `db shell`, `db ui` | No |
| External read-only attaches | No |
| `sql query`, and other `moneybin` commands that use the `Database` helper | Yes |

- **`db query`, `db shell`, and `db ui`** run the DuckDB CLI with a startup command that attaches the encrypted file. The `Database` helper is never in the path. A lock error in the subprocess becomes exit `1` straight away.
- **External read-only attaches** see DuckDB's lock error immediately when they race a moneybin write.
- **Commands that use the project's `Database` helper**, `sql query` included, back off on a lock, reads and writes alike.
    - The backoff starts at 50 ms, grows ×1.5, and caps at 500 ms.
    - They raise a lock error when the write-lock wait budget expires (10 s, fixed at build time).

For the paths that do not retry, wait a few seconds and retry in your own script. Moneybin's exclusive lock windows are short, typically sub-second per imported batch.

If a stale process is blocking a write, **`moneybin db ps`** shows which processes have the file open and **`moneybin db kill`** sends SIGTERM.

For headless or multi-machine deployments, [`database-security.md`](database-security.md) covers active-passive and snapshot-and-copy patterns.

## Get a consistent snapshot

To read a consistent snapshot, back up the file when nothing is writing to it, then query the copy. `db backup` refuses to run while a writer has the file open.

DuckDB does **not** provide snapshot isolation across separate attaches by default. While `moneybin refresh` is running, your external read-only connection sees a moving target. A query started in that window may observe a mix of pre- and post-refresh rows for models that get rebuilt.

For one-off ad-hoc queries this is rarely an issue. For a multi-query analysis where every result must be consistent, take a backup first:

```bash
moneybin db backup --output ~/snapshots/moneybin-$(date +%F).duckdb
```

Then ATTACH the backup file with `READ_ONLY` from your client, using the same [`ATTACH` statement](#duckdb-cli) with the backup's path. The backup is a frozen point-in-time copy, encrypted with the [same key as the live database](database-security.md#what-db-backup-does).

## Open and close the file alongside MoneyBin

Close your client when you finish: an open read-only attach lets MoneyBin read but blocks its writes.

- **Coexistence.** Multiple `READ_ONLY` attaches across processes coexist with each other and with a running moneybin process, except [during an active write](#lock-contention-and-retry). Query freely from your scripts while `moneybin reports` runs in another terminal.
- **Closing.** External attaches don't need an explicit `DETACH` before the moneybin process exits; the underlying file is independent. Closing your client's connection, or letting the process exit, is sufficient.
- **Crashes.** If the moneybin process dies mid-write, DuckDB replays its WAL on the next attach. External attaches that held the file open during the crash may see a stale view; close and reopen.

## Read-only invariant

Read with raw SQL; write through MoneyBin. `db query`, `db shell`, and `db ui` open the database with default permissions for the unlocked profile, so **you can technically `INSERT`/`UPDATE`/`DELETE` from them**. MoneyBin's service/repository write paths are the enforcement boundary for application mutations, and raw SQL is outside that boundary.

> [!WARNING]
> Don't write to `core.*` or `reports.*` from raw SQL. You'll bypass audit logging, and SQLMesh's view contracts will undo your changes on the next `moneybin refresh`.

The safe paths:

- **External clients:** attach with `READ_ONLY` as shown above. DuckDB then rejects writes at the engine level.
- **AI agents:** use the MCP `sql_query` tool or the CLI `moneybin sql query` command. The read-only parser rejects anything that isn't `SELECT`/`WITH`/`DESCRIBE`/`SHOW`.
- **Your own writes to `app.*`:** go through the CLI (`moneybin transactions notes add`, `moneybin transactions tags add`, etc.) or the MCP write tools. They emit `app.audit_log` rows.

## `sql_query` rules (MCP tool and `moneybin sql query` CLI)

These paths take one read-only statement at a time over five schemas, hide declared account and routing numbers, and cap the rows returned. The MCP `sql_query` tool and the `moneybin sql query` CLI command are the agent-safe SQL paths. Both call the same `execute_sql_query` primitive, so every rule below applies identically to both surfaces unless noted.

### What a query may contain

A query is one `SELECT`, `WITH`, `DESCRIBE`, or `SHOW` statement. Write operations, file readers, and URLs are refused. Keyword gates are **regex-based**, with a parse-backed statement check on top. Design your queries accordingly.

- **Allowed top-level statements:** `SELECT`, `WITH`, `DESCRIBE`, `SHOW`. The match is case-insensitive against the leading non-whitespace token.
- **Allowed schemas:** `core`, `app`, `reports`, `raw`, and `prep`.
- **Table names:** leave the database out. Write `core.dim_accounts`, not `moneybin.core.dim_accounts`, which is refused because it would go around the hiding.
- **Blocked anywhere in the query body:** `INSERT`, `UPDATE`, `DELETE`, `DROP`, `CREATE`, `ALTER`, `TRUNCATE`, `REPLACE`, `MERGE`, `COPY`, `ATTACH`, `DETACH`, `EXPORT`, `IMPORT`.
- **Blocked function names:** the table-valued readers `read_csv`, `read_parquet`, `read_json`, `read_ndjson`, `read_text`, `read_blob`, `read_delta`, `read_iceberg`, their `scan_*` aliases, the legacy `parquet_scan`, and `glob(...)`.
- **Blocked literals:** URL schemes (`http://`, `https://`, `s3://`, `az://`, `gcs://`) and any `FROM '...'`/`JOIN '...'` quoted-path replacement scan.
- **Multi-statement input:** rejected.

**Write keywords.** `WITH writes AS (INSERT ...) SELECT ...` is rejected because the body matches `INSERT`. The check is conservative: a `SELECT` with the literal word `INSERT` in a string would also be rejected. Quote or alias around it.

**Blocked functions** would let an agent exfiltrate local files even though they look like SELECTs.

### Why `PRAGMA` and `EXPLAIN` are refused

**`PRAGMA` and `EXPLAIN` are not allowed.** To inspect schema, use `DESCRIBE <table>` or `SHOW ALL TABLES`. For query plans, use `moneybin db query`, which is raw operator access with no privacy middleware.

A statement is executable only if the schema gate can resolve every table it names. These two reference tables while hiding them. A pragma's target is a string literal rather than a table reference, and an `EXPLAIN`'s entire payload is left unparsed. The gate finds no tables in either and passes without having checked anything.

Both were live holes:

- **`PRAGMA storage_info`** returns per-segment min/max statistics that are a *cleartext prefix of the stored values*. It gave a CRITICAL routing number's first eight digits, unmasked. A `SELECT` on the same column returns `*****~a3b54a21`.
- **`EXPLAIN ANALYZE`** **executes** its inner query. It reported row counts from a path meant to return schema text.

### Why multi-statement input is refused

Send one statement per call; input with more than one is refused.

Every statement in `SELECT 1; SELECT routing_number FROM core.dim_accounts` is individually a legal read, so the keyword gates above all pass. But DuckDB returns the last statement's rows while classification reads the first. The query is therefore refused before execution.

The statement count is taken from your query text exactly as DuckDB receives it, so a second statement cannot hide behind a `--` comment. A trailing `; -- comment` or a doubled `;;` is still one statement and runs normally.

### Which schemas a query can read

A query can read `core`, `app`, `reports`, `raw`, and `prep`. The schema gate refuses `meta` and `seeds`.

The limit binds **every statement that names a table**. `DESCRIBE meta.model_freshness` is refused exactly as `SELECT ... FROM meta.model_freshness` is. `meta` and `seeds` remain readable through `db query`/`db shell`/external clients (see [the read surface](#the-read-surface) above). It is the agent-facing path that refuses them.

**`SHOW ALL TABLES` is not covered.** It names no table, so there is nothing for the gate to resolve. DuckDB's catalog listing includes a `column_names` and `column_types` array for every table it lists, including the two fenced schemas. The *shape* of `meta` and `seeds` (table names, column names, types) is therefore still reachable, even though `DESCRIBE` on those tables is refused.

This is a structure disclosure, not a data one: no statement returns their row values. Treat the fence as a row-level boundary, not a structural one. It is the current boundary rather than a guarantee that fenced schemas are invisible.

PDF tables are the exception. Over MCP without the [PDF consent](#rows-stored-from-a-pdf) below, they are listed with empty column arrays, because their column names come from the document.

### How `raw` and `prep` are masked

Most `raw` and `prep` columns are not masked, so expect to see values as stored. Masking follows column declaration, as everywhere else, but few columns in these two schemas are declared.

- **`core`, `app`, and `reports`** declare a `DataClass` (the privacy class that sets a column's tier) for every deployed column, and CI verifies the coverage.
- **`raw` and `prep`** are not covered that way, because column names track each source's export format. `raw.gsheet_<alias>` / `raw.pdf_<alias>` views are minted at connect time from your own spreadsheet headers and document fields.

So in `raw` and `prep`, 70 columns across 36 tables carry an explicit CRITICAL declaration. They use eighteen names and no others:

- Account fields: `account_name`, `account_label`, `account_number`, `account_number_masked`, `source_account_key`
- Routing number: `routing_number`
- The Plaid `mask`
- The account-prefixed composite `match_group_id`
- Ids that can start with an account key: `transaction_id` in the CSV tables, and `source_transaction_id` and `conversion_source_transaction_id` in the combined transaction tables
- The opaque `source_bytes` payload
- SimpleFIN JSON fields: `native_scope`, `original_record`, `original_payload`, `source_errors`, `source_metadata`, and `local_outcomes`.

Every other column is returned as stored, whatever it holds. Two columns need care:

- **`source_account_key`** is masked everywhere except the six `raw.plaid_*` tables, where it is Plaid's own random id.
- **`account_id`** is not declared in either schema because it is MoneyBin's own id. Hand-entered rows in `raw.manual_*` from very old profiles can still hold a bank's number there.

A `raw` read shows the masking in place:

```console
$ uv run moneybin sql query "SELECT source_account_key, routing_number, account_type FROM raw.ofx_accounts ORDER BY source_account_key"
┏━━━━━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━━━┳━━━━━━━━━━━━━━┓
┃ source_account_key ┃ routing_number ┃ account_type ┃
┡━━━━━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━━━╇━━━━━━━━━━━━━━┩
│ ****0001~a5d47670  │                │ CHECKING     │
│ ****0002~3c91be04  │                │ SAVINGS      │
└────────────────────┴────────────────┴──────────────┘
```

What to notice:

- **`source_account_key`** is one of the eighteen declared names, so it comes back as a stand-in.
- **`routing_number`** holds no value on this profile and renders as an empty cell.
- **`account_type`** is not declared and arrives as stored.

### What a hidden value looks like

Numbers in declared columns are replaced before your query runs, so no query returns one from those columns. Undeclared `raw` and `prep` columns, [Google Sheets rows](#google-sheets-rows), and [PDF rows](#rows-stored-from-a-pdf) are outside this. A hidden value reads as follows:

| Hidden value | Reads as |
|---|---|
| Account number | A stand-in with its last four: `****1234~a3b54a21` |
| Routing number | A stand-in without digits: `*****~a3b54a21` |
| `last_four` | Its digits |

The same value has the same stand-in in every hidden column while the process runs, so grouping and joining hidden columns works. `moneybin sql query` starts a new process, so its stand-ins change on each run.

Three things follow:

- A filter on a full number matches nothing.
- Joining a hidden column to one that isn't hidden matches nothing.
- A cast or JSON lookup on a hidden column fails.

To find an account by its number, use `moneybin accounts resolve <number>` or `accounts(view="resolve", query="<number>")`.

### Google Sheets rows

Rows in `raw.gsheet_<alias>` are never masked. You chose the sheet, and its cells come back as you typed them. Drop one with `moneybin gsheet disconnect <connection-id> --purge`, which removes the view and its raw rows.

### Rows stored from a PDF

Rows in `raw.pdf_seeds` and `raw.pdf_<alias>` are not masked either. The MCP tool refuses them with `privacy_pdf_consent_required` until you have remembered consent for that AI app to receive PDF content. `moneybin sql query` in your own terminal always shows them.

Give remembered consent in one of two ways:

- Run `moneybin privacy grant smart-import-parsing --recipient <host>` in your terminal.
- Choose to remember when an import asks.

A one-time approval covers one import and never opens these rows. An app MoneyBin cannot identify cannot open them either.

**Saved PDF layouts** follow the same consent. They keep statement headers and lines in `app.pdf_formats.layout_fingerprint` and `extraction_recipe`. The MCP tool hides those until the consent exists, and `moneybin sql query` returns them as stored.

### Row and time caps

- **Row cap:** `mcp.max_rows` from `MoneyBinSettings` (default **1000**), shared by both surfaces. Results are buffered, not streamed. [Read past the row cap](#read-past-the-row-cap) says how to get the rest.
- **Time cap, MCP:** `mcp.tool_timeout_seconds` (default **30 s**), applied by the MCP tool decorator only. On timeout the active DuckDB statement is interrupted.
- **Time cap, CLI:** `moneybin sql query` has no wall-clock cap. A long query runs until DuckDB finishes it; cap the work yourself with a `LIMIT` or a narrower date filter.

### Read past the row cap

A capped `moneybin sql query` says so under the table, and in `actions` with `--output json`. To read every row, sort by a unique column and page from the start:

```bash
uv run moneybin sql query "SELECT transaction_id, amount FROM core.fct_transactions ORDER BY transaction_id"
uv run moneybin sql query "SELECT transaction_id, amount FROM core.fct_transactions ORDER BY transaction_id OFFSET 1000"
```

Raise `OFFSET` by 1000 each run until the notice stops. Three rules keep pages from skipping or repeating rows:

- If your first run was not sorted, run it again sorted. Its rows are not the first page of the sorted result.
- If no single column is unique, sort by several that are unique together. In a grouped query, that is every `GROUP BY` column.
- Don't sort by a hidden account number. Its stand-in changes on each run.

To get every row at once, export instead. The row cap does not apply to exports:

| You want | Run |
|---|---|
| The [13 main tables](cli-reference.md#export) | `moneybin export bundle` |
| Your own query | [Save it as a report](reports.md#save-your-own-report), then [export the report](reports.md#export-a-report) |

Exported files are not encrypted. By default an export hides account numbers, and one of a saved report also renames your columns; `--unredacted` turns both off. Other values are [exported as your query returns them](reports.md#export-a-report).

To see a saved report in the terminal instead, use `moneybin reports run`, which returns up to 1,000,000 rows unless you pass `--limit`.

### Sensitivity tier and privacy log

The tier is derived per call from the columns your query reads, filters included. It is the max class among them: `low`, `medium`, `high`, or `critical`. [Sensitivity tiers](threat-model.md#sensitivity-tiers) lists what each one covers.

Every MCP call, and every `moneybin sql query` in either output format, is recorded to the per-call privacy log (`privacy.log.jsonl`). An entry holds the tool name, tier, data classes read, and row count. It does **not** hold the query text or row content.

For an AI app on your own computer, the consent ledger records but does not gate, except for statement text and [`raw.pdf_*` rows](#rows-stored-from-a-pdf). Network-connected apps are gated, as the next section describes. See [What the AI Provider Sees](what-the-ai-sees.md).

### When an AI app needs your consent

A local AI app needs no consent, except for statement text and [`raw.pdf_*` rows](#rows-stored-from-a-pdf). A network-connected one does for Medium and High columns.

**A local AI app.** `moneybin sql query` and a local MCP client return amounts, descriptions, and dates with no grant. Masking and the sensitivity tier are the controls.

**An AI app connected over a network** is refused any query that reads Medium or High columns until you grant it consent. That holds for a column in a filter as well as in the output. Before you try to grant it, read [what the consent ledger gates](what-the-ai-sees.md#consent-gates-some-pdf-content-and-network-apps-only), including the current limit on network grants.

### Discover tables with `sql_schema`

To compose against the schema without burning tokens on the full catalog:

1. Call `sql_schema(table=None)` for the compact catalog.
2. Call `sql_schema(table='core.fct_transactions')` for the table you need.

The compact catalog covers only the curated tables, a strict subset of what `sql_query` will read. Those are the interface tables, plus the `raw.gsheet_<alias>` / `raw.pdf_<alias>` seed views minted by an active connection. Every other `raw` and `prep` model and the internal `app` tables are queryable but uncurated.

To see those, call `sql_schema(table='<schema>.*')`, for example `sql_schema(table='raw.*')`. It lists the live relations in one schema with their `kind` (`table` or `view`) and a `curated` flag. The listing is bounded by the same five schemas `sql_query` reads. It never names a relation you cannot then query, and never reaches `meta` or `seeds`.

A relation with `curated: false` has no purpose text or example queries. Read its columns with `sql_query(query='DESCRIBE <schema.name>')`.

## Anti-patterns

[`data-model.md`'s Anti-patterns section](../reference/data-model.md#anti-patterns) is the authoritative list. The load-bearing ones for SQL access:

- Don't `SUM(amount) FROM core.fct_transactions` without filtering `NOT is_transfer`. Transfers double-count within account slices.
- Don't aggregate `core.fct_transactions.amount` and `core.fct_transaction_lines.line_amount` in the same query. Pick one grain, or you get 2× the answer.
- Don't read from `prep.*`. Its shape is unstable and column comments aren't emitted.
- Don't mix `reports.*` sign conventions in one expression. `outflow` is negative; `total_spend` is positive.
- Don't `SUM(amount)` across mixed currencies until FX conversion ships. Filter by `currency_code`.

## Stability promise

Every rename or restructure of a `core.*` or `reports.*` column lands in [`CHANGELOG.md`](../../CHANGELOG.md), before launch and after it. After launch the surface locks: additive changes only, with a deprecation window for anything that has to move.

For scripts, pin to MoneyBin versions in your tooling and re-read the changelog when bumping. Two version axes answer two different questions, and neither substitutes for the other:

- **Schema drift.** `meta.model_freshness` reports `last_changed_at`, `last_applied_at`, and `last_executed_at` per SQLMesh model. Check it for drift between what your script was written against and what is deployed.
- **Client compatibility.** `moneybin db info` reports the running DuckDB version. Check it against the requirement in [DuckDB version compatibility](#duckdb-version-compatibility) above.

## Next steps

Start by running a canonical query from the data model reference.

- [`docs/reference/data-model.md`](../reference/data-model.md): column-level documentation of every table above, with join recipes and canonical queries.
- [`docs/guides/mcp-server.md`](mcp-server.md): the `sql_query` MCP tool and the agent-safe path.
- [`docs/guides/cli-reference.md`](cli-reference.md): every `db` subcommand, `--output` shapes, and envelope details.
