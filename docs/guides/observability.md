<!-- Last reviewed: 2026-12-28 -->
# Observability

What MoneyBin records about itself, how to read it, and what's intentionally NOT recorded. The privacy threat model lives in [`threat-model.md`](threat-model.md); this guide is operational. There are three surfaces:

- **Structured logs** — per-profile log files plus stderr.
- **Persisted metrics** — in the `app.metrics` table.
- **The `system doctor` integrity sweep.**

Transcripts on this page use `uv run moneybin`, the form for a source checkout ([Getting started](getting-started.md)). The other blocks use the bare `moneybin`; from a checkout, put `uv run` in front.

## Logs

Each profile writes one log file per stream per day:

- **Default location.** `<base>/profiles/<profile>/logs/{stream}_YYYY-MM-DD.log`, where `<base>` is the MoneyBin data directory (`~/.moneybin` by default).
- **Streams.** `cli` (CLI command execution), `mcp` (MCP server activity), `sqlmesh` (transform pipeline). SQLMesh is the engine that builds the [derived tables](data-pipeline.md). Its output is routed to its own file and suppressed from the console; WARNING and above still reach stderr.
- **PII.** Nothing filters a line after it is written: each log statement leaves amounts, descriptions, and account numbers out. What may be logged is in [`threat-model.md`](threat-model.md#pii-in-logs).
- **File permissions.** Log files are created with `0600` on POSIX so only the owning user can read them.

### CLI console and verbosity

The CLI prints its requested result on stdout. By default its console logger shows WARNING and ERROR on stderr; INFO and DEBUG diagnostics stay out of the console.

To see INFO and DEBUG diagnostics on stderr, put the root flag `--verbose` before the command, as in `moneybin --verbose import files statement.csv`. The flag raises that CLI console logger to DEBUG. Warnings, errors, and requested results remain visible without `--verbose`.

### Format and file logging

Two settings change the log files, and neither silences the CLI console:

- **`MONEYBIN_LOGGING__FORMAT`** changes file handlers only. `human` is the console format regardless of this setting.
- **`MONEYBIN_LOGGING__LOG_TO_FILE=false`** disables the CLI's daily file, not its stderr handler. Warnings and errors still reach stderr, and `--verbose` still exposes CLI INFO and DEBUG diagnostics there.

This describes CLI console behavior; MCP and SQLMesh use their own stream handlers.

To collect logs elsewhere, pick by format:

- **Human-readable lines:** capture stderr in journald/Docker.
- **JSON:** when file logging is enabled, tail the file or run `moneybin logs <stream> --output json`.

### Log-line shapes

**Human format** (default; single line per record):

```
2026-04-21 14:30:00,123 - moneybin.services.transform_service - INFO - Transforms completed in 4.21s
```

Every file line carries this prefix, whichever process wrote it. The CLI console is the one exception: warnings and `--verbose` diagnostics print there message-only, with no timestamp, logger, or level.

**JSON format** (`MONEYBIN_LOGGING__FORMAT=json`, file output only):

```json
{"timestamp": "2026-04-21T14:30:00.123456+00:00", "logger": "moneybin.services.transform_service", "level": "INFO", "message": "Transforms completed in 4.21s"}
```

Keys on a JSON record:

- **Required on every record:** `timestamp` (ISO 8601 UTC), `logger`, `level`, `message`.
- **`exception`:** holds the formatted traceback when the record carries exception info.
- **Extras:** any non-standard `LogRecord` attribute set via `extra={...}` is copied verbatim alongside the required keys.

**MoneyBin does not currently emit structured event keys** (`event=refresh.completed`, etc.) as a code convention. Today, "did X succeed?" is answered by matching `message` substrings. Stable event names are tracked as a follow-up; until then, treat the `message` field as best-effort prose, not a contract.

### Reading logs

`moneybin logs <stream>` shows a stream's most recent lines, 20 by default. Flags filter them. A plain read tails the file:

```console
$ uv run moneybin logs cli -n 5
Logs · cli · requested line cap 5

2026-12-24 18:12:23,383 - moneybin.services.account_service - INFO - Listed 4 accounts
2026-12-24 18:12:24,336 - moneybin.cli.utils - INFO - Using profile: demo
2026-12-24 18:12:24,336 - moneybin.cli.utils.profile_source - INFO - Profile resolved from config.yaml
2026-12-24 18:12:25,442 - moneybin.cli.utils - INFO - Using profile: demo
2026-12-24 18:12:25,442 - moneybin.cli.utils.profile_source - INFO - Profile resolved from config.yaml

```

The header names the stream and the cap that was requested, not the number of lines found. The stream argument, the follow and prune flags, and `--print-path` are in the generated [`logs` CLI reference](../reference/cli/logs.md).

Four behaviours the flag list does not carry:

- **`moneybin logs` is a leaf command.** A bare invocation exits `2` with a usage error.
- **`--since` and `--until` accept a duration** (`5m`, `1h`, `7d`) or an ISO-8601 timestamp.
- **`--since` filters the last `-n` lines** (20 by default), not the whole file. With `--level` or `--grep`, it filters ten times that many. Raise `-n` to cover the window.
- **`--level`, `--grep`, `--since`, `--until`, and `--output json` work on every stream**, in either log format. They read the newest file only. A line with no prefix, such as a traceback, belongs to the record above it.

### Log rotation

MoneyBin does **not** rotate log files itself. The daily filename rolls over at midnight, but old files accumulate until you prune them. If retention matters more than recent detail, prune by age; if disk matters more, rotate by size.

To prune by age on a schedule:

```bash
# Idempotent prune from cron / systemd timer
0 3 * * * moneybin logs --prune --older-than 30d
```

Or hand the directory to `logrotate(8)` (Linux):

```
/home/youruser/.moneybin/profiles/*/logs/*.log {
    daily
    rotate 30
    compress
    missingok
    notifempty
    create 0600 youruser youruser
}
```

macOS users can drop an equivalent stanza into `/etc/newsyslog.d/`.

#### Expected log size

For a size to start from, use one measured run. Building the family demo profile (4 accounts, 2,886 transactions) and running one `moneybin refresh` wrote, to that day's files:

- **`cli` stream:** 16 KB.
- **`sqlmesh` stream:** 324 KB.

The transform pipeline produces roughly twenty times the volume the commands do. It scales with how much each run rebuilds, not with how many commands you ran. A heavy import or transform run can push the `sqlmesh` log into the tens of megabytes.

### Disabling file logging

Set `MONEYBIN_LOGGING__LOG_TO_FILE=false` (or `log_to_file: false` in your profile config) to skip file handlers entirely. To write the profile setting, run `moneybin profile set logging.log_to_file false` ([Profiles](profiles.md#profile-lifecycle-cli)). Stderr output is unaffected — point your container, journald, or service manager at stderr to capture it elsewhere.

## Metrics

MoneyBin keeps 16 usage metrics: what its main operations processed, how often they failed, and how long they took. They stay in your profile's database. Read them with `moneybin stats` or by querying `app.metrics` directly. To query the table, pass SQL to `moneybin sql query` or `moneybin db query` ([Direct SQL access](sql-access.md#choose-a-query-path)).

**There is no HTTP `/metrics` endpoint.** DuckDB (`app.metrics`) is the only sink, and nothing listens on a port. A Prometheus or OTel scraper needs a shim you write against `moneybin stats` or `app.metrics`.

- **Storage.** The `app.metrics` table in the per-profile encrypted DuckDB. Each session appends one row per metric and set of labels.
- **Backend.** The `prometheus_client` in-process registry, used for its instrument API, not its HTTP exposition.
- **Totals.** A session is one CLI command, or one run of `moneybin mcp serve`. Each starts from zero and saves its own numbers. `moneybin stats` adds the sessions up.

### Reading metrics

A bare `moneybin stats` prints every metric recorded so far. This demo profile has run one refresh, then imported one CSV file of two transactions, which refreshes again:

```console
$ uv run moneybin stats
Metrics
Scope:    All recorded metrics
Recorded: 6 across 4 domains
Import pipeline
Import Records (source type: csv):          2 total
Import Duration Seconds (source type: csv): 0.29 s over 1 session
SQLMesh transforms
SQLMesh Run Duration Seconds (model: transform_apply): 12.46 s over 2 sessions
Account identity resolution
Account Link Outcomes (result: minted_new): 1 total
Categorization
Categorization Auto Rate: 0.86
Categorize Errors:        0 total
```

`--metric` narrows by name substring. It matches the metric name, not the header, and the `Scope:` line restates the filter:

```console
$ uv run moneybin stats --metric import
Metrics
Scope:    Recorded metrics — metric family 'import'
Recorded: 2 across 1 domain
Import pipeline
Import Records (source type: csv):          2 total
Import Duration Seconds (source type: csv): 0.29 s over 1 session
```

`--since` adds up only the sessions saved within that window. `--metric`, `--since`, `--output`, and the other flags are in the generated [`stats` CLI reference](../reference/cli/stats.md).

#### What each number means

Each metric type has its own form:

- **Counters** print `N total`, the sum over every saved session.
- **Durations** (stored as `histogram`) print `X s over N sessions`. `X` is the total time, and `N` is how many sessions saved this metric. `N` is not the number of runs.
- **Gauges** print the latest value. The only one is Categorization Auto Rate. It is the share of transactions needing a category that got one without you picking it, so `0.86` means 86%.

A metric with labels prints nothing until something records it. The one counter without labels, Categorize Errors, prints `0 total`.

#### JSON output

`stats --output json` emits `{"metrics": [...]}`. Each entry carries `name`, `type`, `labels`, `value`, `snapshots`, and `last_recorded`. `snapshots` is the number of saved sessions. The jq path is `.metrics[]`, not `.data[]`, and there is no top-level `status` to match on.

It is one of the operations-metadata reads that stay off the standard response envelope, along with `logs`, `migrate status`, `db info`, and `db ps`.

### When metrics are saved

Metrics are written once per session, at the end:

- **CLI runs** flush from an `atexit` hook.
- **`moneybin mcp serve`** flushes when the server closes its database. A long-lived MCP session writes nothing to `app.metrics` until it shuts down.

There is no interval flush and no setting to configure one.

**A session that only reads saves nothing.** The flush is skipped when no write connection was opened, so that a read never takes the write lock just to save counters. Totals are therefore a lower bound, most of all for MCP tool calls and report runs. Two failures are often missed the same way: an export that fails from the command line, and a command that gives up waiting for the write lock.

### What's tracked

Each metric is here because its answer would change what you do next. A stored name is the one below with `moneybin_` in front.

| Question | Metrics | Labels |
|---|---|---|
| Which file types do you import, which fail, and how long does a successful import take? | `import_records`, `import_errors`, `import_duration_seconds` | `source_type`; errors add `error_type`. Records are transaction rows; errors are failed files |
| Is bank sync working, and is it the bank or MoneyBin that fails? | `sync_pull_outcomes`, `sync_institution_errors`, `sync_pull_duration_seconds` | Outcomes have `provider` and `status`; errors have `error_code`; durations have `provider` |
| How long does rebuilding the tables take? | `sqlmesh_run_duration_seconds` | `model`: `transform_apply` or `transform_restate` |
| How much categorizing is left to you, and do category commits crash? | `categorization_auto_rate`, `categorize_errors` | none |
| Does MoneyBin find duplicates itself? | `dedup_matches` | `match_tier`, `decided_by` |
| Are accounts recognized across sources? | `account_link_outcomes` | `result`; `minted_new` means a new account was created |
| Which export formats are used, and do they succeed? | `export_runs` | `subject_kind`, `format`, `destination_kind`, `redaction_mode`, `outcome` |
| Which kinds of report are run, and do they fail? | `user_report_runs` | `tier` (`builtin`, `extension`, or `user` for saved ones), `outcome` |
| Which MCP tools does your assistant use, and which fail or run slowly? | `mcp_tool_calls`, `mcp_tool_duration_seconds` | `tool_name`; calls add `outcome` |
| Do sessions block each other past the wait limit? | `db_write_lock_timeout` | `operation_type` |

A partly complete sync counts as `failed`. A call to a tool that does not exist counts under the tool name `unknown`.

Older versions recorded many more. Their rows stay in `app.metrics`, and `moneybin stats` leaves them out.

There is no `profile` label, because each profile has its own `app.metrics` table.

### `app.metrics` schema

Each row is one session's value for one metric and one set of labels.

| Column | Type | Purpose |
|---|---|---|
| `metric_name` | `VARCHAR NOT NULL` | Metric name, e.g. `moneybin_import_records` |
| `metric_type` | `VARCHAR NOT NULL` | `counter`, `gauge`, or `histogram` (`CHECK`-constrained) |
| `labels` | `JSON` | Label key-value pairs as a JSON object |
| `value` | `DOUBLE NOT NULL` | Counter/gauge value, or histogram sum |
| `bucket_bounds` | `DOUBLE[]` | Histogram upper bounds; `NULL` for counter/gauge |
| `bucket_counts` | `BIGINT[]` | Histogram cumulative bucket counts; `NULL` for counter/gauge |
| `recorded_at` | `TIMESTAMPTZ NOT NULL` | When the session saved the row |

### Add a metric

1. Name the question it answers and what you would do differently. With no such question, write a log line instead.
2. Declare the metric in `src/moneybin/metrics/registry.py`, with the question as its comment. Prefer labels with a known set of values over open strings. A histogram must measure seconds, because `stats` prints every histogram as a duration.
3. Give it a heading in `METRIC_DOMAINS`, in the same file. For a counter, the key is the declared name minus its `_total`, because the flush strips that suffix.
4. Record it at the call site, in a process that also writes to the database; otherwise it is never saved. Use `METRIC.labels(...).inc()` or `.observe()`. There is no generic instrumentation decorator.

A test fails when a metric has no heading, or a heading has no metric. Headings print in the order `METRIC_DOMAINS` lists them.

## `moneybin system doctor`

`moneybin system doctor` checks data integrity. This read-only sweep asks whether the pipeline is internally consistent right now. Each check, called an invariant, passes, warns, fails, or is skipped. A clean sweep prints one line. The family demo profile warns instead, even immediately after `moneybin refresh`:

```console
$ uv run moneybin system doctor
! net_worth_stale_balance — 4 account(s) in net worth have no balance observed in the last 30 days,
so their balances are carried forward — import a recent statement, sync, or record one with
`moneybin accounts balance assert` and run `moneybin refresh` <!-- cli-invocation-ok: real CLI output quoting two valid commands back to back; the fenced-block tokenizer doesn't split inline backtick spans the way prose does -->
   Affected: account:****0001, account:****0002, account:****0003, account:****0004

69 invariants checked across 2,886 transactions — 68 passing, 1 warn, 0 skipped
```

The trailing HTML comment on the `refresh` line is not CLI output. The docs gate needs it on any transcript line that quotes two commands.

The synthetic history's fixed end date (2025-12-31) is now more than 30 days in the past, which is what the warning reports.

`Affected` prints each account as `account:` and the last four digits of its id (`SYN00420001` shows as `****0001`). The line identifies the account without printing the id.

`--verbose` names each invariant that ran, passing ones included, plus the affected IDs on anything failing. It goes after the command and is separate from the [root `--verbose`](#cli-console-and-verbosity):

```console
$ uv run moneybin system doctor --verbose
✓ fct_transactions_fk_integrity
✓ fct_investment_transactions_fk_integrity
✓ fct_investment_transactions_sign_convention
✓ fct_investment_transactions_uniqueness
✓ fct_transactions_sign_convention
✓ bridge_transfers_balanced
✓ transform_model_presence
```

The other 62 invariant rows and the closing summary line are cut. `--full` scans every protected `app.*` row instead of a sample, and `--output json` returns [the envelope below](#json-envelope-shape). Both are in the generated [`system` CLI reference](../reference/cli/system.md).

Exit codes:

- `0` if every invariant passes, warns, or is skipped.
- `1` if any fails.

The equivalent agent call is `system_status(sections=['doctor'], detail='full')` — the same checks in the standard response envelope.

### What it audits

The checks run via `DoctorService`:

- **SQLMesh named audits** attached to core models:
    - `core.fct_transactions`: FK integrity and sign convention.
    - `core.fct_investment_transactions`: FK integrity, sign convention, and uniqueness.
    - `core.bridge_transfers`: transfer-pair balance.
- **Transform model presence** — the SQLMesh models the pipeline expects are materialized.
- **Dedup reconciliation** and **cross-source duplicates** — duplicate account overlap, plus cross-source duplicate transactions that have no merge proposal.
- **Categorization coverage** — share of the transactions that need a category that have one. Warns (not fails) when under 50%.
    - Scoped to `core.fct_transactions.is_categorizable`.
    - Transfer legs, archived accounts, and transactions whose account never resolved are out.
- **Currency integrity** — profile currencies and rows carrying an unknown currency.
- **Protected `app.*` audit coverage** — one check per repository-wrapped table, verifying every mutation left an audit-log row.
    - Tables: `user_categories`, `categorization_rules`, `account_settings`, `balance_assertions`, `imports`, and the rest.
    - Sampled over recent rows by default; `--full` scans the whole table.
- **Orphaned app state** — `app.*` rows pointing at accounts, categories, or transactions that no longer exist.
- **13 investment checks**, in three groups:
    - Records: staging rejects, opening-lot review, unmodeled legs, source overlap.
    - Holdings and securities: holdings-snapshot divergence, unresolved securities, conflicting security references, unreported and phantom holdings.
    - Prices: price disagreement, unpriced holdings, stale prices, unmapped price sources.

### JSON envelope shape

`--output json` returns the standard [`ResponseEnvelope`](cli-reference.md#output-envelopes) on one line; `jq` is doing the indenting here:

```console
$ uv run moneybin system doctor --output json | jq .
{
  "status": "ok",
  "summary": {
    "total_count": 1,
    "returned_count": 1,
    "has_more": false,
    "sensitivity": "low",
    "display_currency": null
  },
  "data": {
    "passing": 68,
    "failing": 0,
    "warning": 1,
    "skipped": 0,
    "transaction_count": 2886,
    "invariants": [
      {
        "name": "fct_transactions_fk_integrity",
        "status": "pass",
        "detail": null,
        "affected_ids": [],
        "recovery_actions": []
      },
      {
        "name": "investment_unmapped_price_source",
        "status": "pass",
        "detail": null,
        "affected_ids": [],
        "recovery_actions": []
      }
    ]
  },
  "actions": []
}
```

The 67 `invariants` entries between the first and the last are cut; this command writes nothing to stderr. `summary.total_count` counts the sweep, not its invariants — the per-invariant tallies are `data.passing` and `data.failing`.

On failure (exit `1`), three things change:

- The top-level `status` flips to `"error"`.
- An `error` object appears: `{"code": "audit_invariant_failure", "message": "N invariant(s) failing"}`.
- The offending entries in `data.invariants[]` carry `"status": "fail"` with `detail` set to `"N violation(s)"`.

Match on `data.invariants[].status == "fail"` (or top-level `status == "error"`) to drive alerts. `affected_ids` is populated only when `--verbose` is passed.

## Programmatic monitoring

To monitor MoneyBin from an agent or a watchdog script, poll a command with `--output json` and match on its fields. There is **no event subscription, webhook, or push notification**. Every access pattern below is a pull, so a watchdog runs one of them on a timer it sets itself.

- **Tail logs**: `moneybin logs <stream> --output json | your-event-handler`, polled on a timer.
    - JSON keys are fixed (`timestamp`, `logger`, `level`, `message`). `message` substring matching is the current contract for event detection.
    - Each poll reads the last 20 lines unless `-n` raises it. Set `--since` to the timer interval and `-n` high enough to cover it.
    - `--output json` applies only to the backfill (the lines printed before `-f` starts following), and returns a bare JSON array rather than the standard envelope.
    - Once `-f` starts following, every new line is echoed as raw text. A follow loop and a JSON parser cannot be combined.
- **Poll metrics**: `moneybin stats --output json` on a timer. Reads the totals per `(metric_name, labels)` from `app.metrics`.
- **Poll health**: `moneybin system doctor --output json` (CLI) or `system_status(sections=['doctor'], detail='full')` (agent surface). Match on `data.invariants[].status` or top-level `status`.
- **Cost signals**: MoneyBin does not call hosted LLMs and does not track token cost. If your agent (Claude Code, Codex, etc.) drives MoneyBin via MCP, cost tracking is your client's responsibility.

For consolidated CLI exit-code and MCP error-envelope taxonomy, see [`cli-reference.md`](cli-reference.md) and [`mcp-server.md`](mcp-server.md) respectively.

## When something last succeeded

To answer "when did X last succeed," ask for sync state and search the log for refreshes.

- **Per-institution sync state**: `moneybin sync status --output json | jq '.data.connections[] | {institution_name, last_sync, error_code}'`. Look for rows where `error_code` is non-null or `last_sync` is older than your alert threshold.
- **Refresh log**: `moneybin logs cli -n 500 --grep "Transforms completed"`. It reads today's file only, so no match means no successful refresh from the command line in the lines searched today. For one your assistant ran, search the `mcp` stream.

## Alerting recipes

Three patterns that compose with the cron / systemd timer of your choice. The log recipe uses `message` substring matching because stable event names are not yet a code convention (see [Log-line shapes](#log-line-shapes)).

### Doctor failure

The canonical pipeline-health check:

```bash
moneybin system doctor --output json \
  | jq -e '.status == "ok"' >/dev/null \
  || /usr/local/bin/alert "MoneyBin doctor failed on $(hostname)"
```

### Stale sync

No successful pull in the last 24h:

```bash
stale=$(moneybin sync status --output json \
  | jq -r '.data.connections[] | select(.error_code != null or .last_sync < (now - 86400 | strftime("%Y-%m-%dT%H:%M:%SZ"))) | .institution_name')
[ -n "$stale" ] && /usr/local/bin/alert "moneybin: stale sync — $stale"
```

### Lock-contention spike

Count `DatabaseLockError` events per hour. Add `-n` to the `moneybin logs` call before you schedule it: `--since` filters the last `-n` lines, 20 by default.

```bash
count=$(moneybin logs mcp --since 1h --output json \
  | jq '[.[] | select(.message | contains("DatabaseLockError"))] | length')
[ "$count" -gt 5 ] && /usr/local/bin/alert "moneybin: $count lock errors in last hour"
```

Run it once per stream: `mcp` for the server, `cli` for command-line runs. `moneybin logs` reads the newest file only, so once a new day's file exists, a run misses the previous day's lines.

## Headless and container deployment

The CLI assumes operator presence for unlock and recovery flows; everything else is scriptable. For the encryption-key injection contract and recovery flow when the headless host loses its key, see [`database-security.md`](database-security.md).

### systemd unit

A long-running MCP server, with the key injected from a secret manager. The `...` stands for that injected key; do not paste the key into the unit body. Supply it through a `chmod 0600` `EnvironmentFile` instead, as in [Systemd](database-security.md#systemd).

For a profile other than `default`, the variable name changes: see [Supply the key through an environment variable](database-security.md#supply-the-key-through-an-environment-variable).

```ini
[Unit]
Description=MoneyBin MCP server
After=network-online.target

[Service]
Type=simple
User=moneybin
Environment=MONEYBIN_PROFILE=default
Environment=MONEYBIN_PROFILE__DEFAULT__DATABASE__ENCRYPTION_KEY=...
Environment=MONEYBIN_LOGGING__LOG_TO_FILE=false
Environment=MONEYBIN_LOGGING__FORMAT=human
ExecStart=/usr/local/bin/moneybin mcp serve
Restart=on-failure
StandardError=journal

[Install]
WantedBy=multi-user.target
```

With `LOG_TO_FILE=false`, stderr is captured by journald (`journalctl -u moneybin`). If you switch to `LOG_TO_FILE=true`, the per-profile log files coexist with journald — both receive output.

### Docker healthcheck

Fail the container if pipeline integrity breaks:

```dockerfile
HEALTHCHECK --interval=5m --timeout=30s --start-period=1m \
  CMD moneybin system doctor || exit 1
```

## What is NOT recorded

- **Account numbers, descriptions, merchant names.** Log statements leave them out. They live in DuckDB tables because that is where they have to live, and the database is encrypted at rest.
- **Dollar amounts in log lines.** Log statements leave them out.
- **PII in error messages.** CLI and MCP error envelopes return generic messages. Stack traces with financial data in locals are caught at the boundary (see `.claude/rules/security.md`).
- **User-supplied passphrases.** Read via keyring or env var, never written to logs.
- **Telemetry, analytics, update checks.** None — the MoneyBin client is silent on the network unless you explicitly invoke `moneybin sync`. See the network-boundary section in [`threat-model.md`](threat-model.md#network-boundary).

## Next steps

- [Threat model](threat-model.md): the source of truth for what crosses each boundary. This guide tells you where to look for evidence.
- [`system` CLI reference](../reference/cli/system.md): every `system doctor` flag.

## About these transcripts

For `moneybin stats`, the profile was built by `moneybin demo`, refreshed with `moneybin refresh`, and given one small CSV file.
