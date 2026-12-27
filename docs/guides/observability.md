<!-- Last reviewed: 2026-12-26 -->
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
2026-04-21 14:30:00,123 - moneybin.orchestration.refresh - INFO - Refresh complete in 4.21s
```

Every file line carries this prefix, whichever process wrote it. The CLI console is the one exception: warnings and `--verbose` diagnostics print there message-only, with no timestamp, logger, or level.

**JSON format** (`MONEYBIN_LOGGING__FORMAT=json`, file output only):

```json
{"timestamp": "2026-04-21T14:30:00.123456+00:00", "logger": "moneybin.orchestration.refresh", "level": "INFO", "message": "Refresh complete in 4.21s"}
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

Read metrics with `moneybin stats` or by querying `app.metrics` directly. To query the table, pass SQL to `moneybin sql query` or `moneybin db query` ([Direct SQL access](sql-access.md#choose-a-query-path)).

**There is no HTTP `/metrics` endpoint.** DuckDB (`app.metrics`) is the only sink, and nothing listens on a port. A Prometheus or OTel scraper needs a shim you write against `moneybin stats` or `app.metrics`.

- **Storage.** Persisted to the `app.metrics` table in the per-profile encrypted DuckDB. Each flush appends a snapshot row per (metric, labels).
- **Backend.** `prometheus_client` in-process registry — used for its instrument API, not its HTTP exposition.
- **Counter restore.** On startup, counters are restored from the most recent snapshot so lifetime totals survive restarts. Gauges (point-in-time values) are not restored — after a restart, gauges read `0` until the next observation.

### Reading metrics

A bare `moneybin stats` prints every subsystem that has a snapshot:

```console
$ uv run moneybin stats
Metrics
Scope:    All recorded metrics
Recorded: 77 across 16 domains
Investment matching
Investment Match Duration Seconds (operation: plan): 1 snapshots (sum=2.43 s)
Import pipeline
Import Batch Size:           1 snapshots (sum=0.00 files)
Inbox Sync Duration Seconds: 1 snapshots (sum=0.00 s)
Tabular import
OFX Fitid Collision Repaired: 0 total
PDF Extraction Confidence:    1 snapshots (sum=0.00 score)
PDF Replay Guard Failure:     0 total
Smart import confirmation
Import Detection Score: 1 snapshots (sum=0.00 score)
```

Another 82 lines follow, under the headers from SQLMesh transforms through User-created reports. The three header lines lead with the scope and the totals — 77 metrics across 16 domains — before the first subsystem block.

`--metric` narrows to one family by name substring. It matches the header's metrics, not the header, and the `Scope:` line restates the filter:

```console
$ uv run moneybin stats --metric import
Metrics
Scope:    Recorded metrics — metric family 'import'
Recorded: 2 across 2 domains
Import pipeline
Import Batch Size: 1 snapshots (sum=0.00 files)
Smart import confirmation
Import Detection Score: 1 snapshots (sum=0.00 score)
```

`--metric`, `--since`, and `--output` are in the generated [`stats` CLI reference](../reference/cli/stats.md).

#### How to read a line

`stats` returns the most recent snapshot per `(metric_name, labels)` and groups the result under a header per subsystem. Cumulative counters are not summed across snapshots — that would double-count. Each metric type has its own form:

- **Counters:** `N total`.
- **Gauges:** `value`.
- **Histograms:** `N snapshots (sum=X <unit>)`. The unit is [declared, not derived from the name](#where-units-and-subsystems-come-from).

**`N` counts stored snapshots, not observations.** A snapshot is one flush, and a flush writes the metric's running total. So `4 snapshots` means the metric was written four times. It says nothing about how many files were imported or how many queries ran.

#### JSON output

`stats --output json` emits `{"metrics": [...]}`. Each entry carries `name`, `type`, `labels`, `value`, `snapshots`, and `last_recorded`. The jq path is `.metrics[]`, not `.data[]`, and there is no top-level `status` to match on.

It is one of the operations-metadata reads that stay off the standard response envelope. `logs`, `migrate status`, `db info`, and `db ps` are the others. With the `db query` operator bypass, the CLI reference names all six.

### Flush cadence

Metrics are written once per session, at the end:

- **CLI runs** flush from an `atexit` hook.
- **`moneybin mcp serve`** flushes when the server closes its database. A long-lived MCP session writes nothing to `app.metrics` until it shuts down.

There is no interval flush and no setting to configure one. Flushes are skipped when no write connection was opened that session: read-only invocations don't take a write lock just to persist counters.

### What's tracked

Families (see `src/moneybin/metrics/registry.py` for the complete list):

- **Import** — record counts, durations, errors, inbox outcomes, batch sizes; format-detection and batch lifecycle for tabular/OFX.
- **SQLMesh transforms** — per-model run duration.
- **Dedup & transfer detection** — pairs scored, matches, confidence distribution, pending-review gauge.
- **Categorization** — auto-rate, rule firings, matcher outcomes, write-skip-by-precedence, post-commit snowball latency, per-merchant exemplar counts.
    - Write-skip-by-precedence counts writes skipped because a higher-priority source already categorized the row.
    - The post-commit snowball is the pass that applies a new commit to the remaining uncategorized rows.
- **Account matching** — outcome counters during tabular import.
- **MCP server** — per-tool call counts and duration.
- **Sync (Plaid via `moneybin-sync`)** — pull duration and outcomes, transactions loaded, per-institution errors by code, refresh-token rotation, connect-flow outcomes.
- **CLI text rendering** — `--wide` requests and column omissions per command, and invocations of commands that are still stubs.
- **Audit log**, **Database** (query duration), **Synthetic data** — counters and durations.

The CLI text rendering metrics persist only on sessions that also write business data, because of the [flush rule](#flush-cadence) above. Read the wide-versus-omitted ratio as a direction to look, never as a census.

Every metric is recorded manually (`METRIC.labels(...).inc()` / `.observe()`) at the call site that matters — there is no generic instrumentation decorator.

### Naming and labels

All metric names are prefixed `moneybin_` and registered in `src/moneybin/metrics/registry.py`. Label conventions are family-local. There is no single global set, and there is no `profile` label (each profile has its own `app.metrics` table). Common labels you will see:

- `source_type` (import family) — `ofx`, `csv`, `pdf`, `tabular`, etc. Bounded by the import-format catalog.
- `tool_name` (MCP family) — one value per registered MCP tool.
- `model` (SQLMesh family) — qualified model name, e.g. `core.fct_transactions`.
- `provider` (sync family) — `plaid` today.
- `error_code` (sync errors) — Plaid error codes like `ITEM_LOGIN_REQUIRED`, `INSTITUTION_DOWN`, `RATE_LIMIT_EXCEEDED`.
- `outcome` / `status` / `result` (import, sync, account match) — small enumerated sets per metric.
- `command` (CLI rendering family) — the underscored command path, e.g. `reports_run`, `transactions_list`. The same derivation the audit trail uses, so a counter and an audit row name one command the same way.
- `merchant_id` (categorization exemplar gauge) — unbounded in principle; an exemplar gauge alarm fires above 200 per merchant.

Cardinality is bounded by the underlying domain in every case except `merchant_id`. If you ship a `moneybin_*` metric, prefer labels with a known enumeration over open strings.

### `app.metrics` schema

Each row is one metric's value, for one set of labels, at one flush. For a counter, `metric_name` omits the declared `_total` suffix, because the flush strips it.

| Column | Type | Purpose |
|---|---|---|
| `metric_name` | `VARCHAR NOT NULL` | Prometheus metric name (e.g. `moneybin_import_records_total`, stored as `moneybin_import_records`) |
| `metric_type` | `VARCHAR NOT NULL` | `counter`, `gauge`, or `histogram` (`CHECK`-constrained) |
| `labels` | `JSON` | Label key-value pairs as a JSON object |
| `value` | `DOUBLE NOT NULL` | Counter/gauge value, or histogram sum |
| `bucket_bounds` | `DOUBLE[]` | Histogram upper bounds; `NULL` for counter/gauge |
| `bucket_counts` | `BIGINT[]` | Histogram cumulative bucket counts; `NULL` for counter/gauge |
| `recorded_at` | `TIMESTAMP NOT NULL` | Snapshot timestamp |

### Where units and subsystems come from

This section matters when you add a metric. The unit and the subsystem are both declared in `src/moneybin/metrics/registry.py`, not derived from the metric name.

**The unit** comes from `HISTOGRAM_UNITS`. Nine histograms end in one of five suffixes naming a *dimension* rather than a unit: `_batch_size`, `_score`, `_confidence`, `_ratio`, `_rows_affected`. `moneybin_import_batch_size` counts files, a fact that lives only in the declaration. Adding a histogram without adding its unit fails a test rather than printing an unlabelled figure.

**The subsystem** comes from `METRIC_DOMAINS` beside it, because a name's leading token is not a subsystem. Categorization declares metrics under five prefixes: `categorization_`, `categorize_`, `auto_rule_`, `rule_` and `merchant_exemplar_count`. Grouping on the first underscore scattered that one subsystem across four headers.

Blocks print in the registry's declaration order. A metric name kept from an older version prints under `Other` rather than vanishing.

Both tables key on the name `app.metrics` stores. For a counter, that is the declaration minus its `_total`, because the flush strips that suffix. `Counter("…_records_total")` is looked up as `…_records`.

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
- **Poll metrics**: `moneybin stats --output json` on a timer. Reads the latest snapshot per `(metric_name, labels)` from `app.metrics`.
- **Poll health**: `moneybin system doctor --output json` (CLI) or `system_status(sections=['doctor'], detail='full')` (agent surface). Match on `data.invariants[].status` or top-level `status`.
- **Cost signals**: MoneyBin does not call hosted LLMs and does not track token cost. If your agent (Claude Code, Codex, etc.) drives MoneyBin via MCP, cost tracking is your client's responsibility.

For consolidated CLI exit-code and MCP error-envelope taxonomy, see [`cli-reference.md`](cli-reference.md) and [`mcp-server.md`](mcp-server.md) respectively.

## Staleness signals

To answer "when did X last succeed," combine three sources. Do not read it from a gauge: lifetime counters survive restarts; freshness gauges don't.

- **Per-institution sync state**: `moneybin sync status --output json | jq '.data.connections[] | {institution_name, last_sync, error_code}'`. Look for rows where `error_code` is non-null or `last_sync` is older than your alert threshold.
- **Refresh log**: `moneybin logs cli -n 500 --grep "Refresh complete"` — no match means no successful refresh in the lines searched.
- **Metric snapshot recency**: query `app.metrics` for the latest `recorded_at` per metric — a successful pipeline writes there at every flush.

Two things to know before you run the query below against `app.metrics`:

- **Drop `_total` from the metric name.** Stored counter names omit it, so filter on `moneybin_sync_pull_outcomes`. As written, the query matches no rows.
- **`last_seen` is a flush time, not a pull time.** A session writes its pull counts when it ends. For the last successful sync, use `last_sync` from `moneybin sync status`.

```sql
-- "When did each sync provider last succeed?"
SELECT json_extract_string(labels, '$.provider') AS provider,
       MAX(recorded_at) AS last_seen
FROM app.metrics
WHERE metric_name = 'moneybin_sync_pull_outcomes_total'
  AND json_extract_string(labels, '$.status') = 'success'
GROUP BY 1;
```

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

For `moneybin stats`, the profile was built by `moneybin demo` and then refreshed with `moneybin refresh`, which flushed each metric once. `snapshots` counts those flushes, not observations.
