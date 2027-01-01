"""The usage counters MoneyBin keeps, shown by ``moneybin stats``.

Each one answers a question that would change what someone does next, and its
comment names that question. A new counter needs the same: with no question to
answer, write a log line instead.

Define it here, give it a heading in ``METRIC_DOMAINS``, and record it at the
call site (``IMPORT_RECORDS_TOTAL.labels(source_type="csv").inc(12)``). Record it only
in a process that also writes to the database: the others never save.
"""

from prometheus_client import Counter, Gauge, Histogram

# Which file types are used, how often do they fail, and how long do they take?
IMPORT_RECORDS_TOTAL = Counter(
    "moneybin_import_records_total",
    "Total records imported across all sources",
    ["source_type"],
)
IMPORT_DURATION_SECONDS = Histogram(
    "moneybin_import_duration_seconds",
    "Duration of import operations in seconds",
    ["source_type"],
)
IMPORT_ERRORS_TOTAL = Counter(
    "moneybin_import_errors_total",
    "Total import errors by source and error type",
    ["source_type", "error_type"],
)

# Is bank sync working, and is it the bank or MoneyBin that fails?
SYNC_PULL_OUTCOMES_TOTAL = Counter(
    "moneybin_sync_pull_outcomes_total",
    "Pull outcomes by provider and status (success or failed).",
    ["provider", "status"],
)
SYNC_INSTITUTION_ERRORS_TOTAL = Counter(
    "moneybin_sync_institution_errors_total",
    "Per-institution sync errors by provider error code.",
    ["error_code"],
)
SYNC_PULL_DURATION_SECONDS = Histogram(
    "moneybin_sync_pull_duration_seconds",
    "End-to-end duration of a sync pull.",
    ["provider"],
)

# Are messages being refused locally, or is delivery decryption slow?
SYNC_DECRYPTION_DURATION_SECONDS = Histogram(
    "moneybin_sync_decryption_duration_seconds",
    "Time to authenticate and decrypt a sync message, by outcome.",
    ["outcome"],
)
SYNC_DECRYPTION_OUTCOMES_TOTAL = Counter(
    "moneybin_sync_decryption_outcomes_total",
    "Authenticated sync messages and local refusals.",
    ["outcome"],
)

# How long does rebuilding the tables take?
SQLMESH_RUN_DURATION_SECONDS = Histogram(
    "moneybin_sqlmesh_run_duration_seconds",
    "Duration of SQLMesh model runs in seconds",
    ["model"],
)

# Are duplicates found by MoneyBin or left for the user?
DEDUP_MATCHES_TOTAL = Counter(
    "moneybin_dedup_matches_total",
    "Total duplicate records matched and merged",
    ["match_tier", "decided_by"],
)

# Are accounts recognized across sources, or does the user have to say?
ACCOUNT_LINK_OUTCOMES_TOTAL = Counter(
    "moneybin_account_link_outcomes_total",
    "Outcomes of cross-source account identity resolution (AccountResolver)",
    ["result"],
)

# How much categorizing is left to the user, and do category commits crash?
CATEGORIZATION_AUTO_RATE = Gauge(
    "moneybin_categorization_auto_rate",
    "Fraction of transactions needing a category that got one without the "
    "user picking it (0.0-1.0), as of the last refresh",
)
# A gauge starts at 0, which would read as "nothing categorized". NaN marks it
# unset, and the flush skips it.
CATEGORIZATION_AUTO_RATE.set(float("nan"))
CATEGORIZE_ERRORS_TOTAL = Counter(
    "moneybin_categorize_errors_total",
    "Number of categorize_items calls that raised before returning a result",
)

# Which export formats are used, and do they succeed?
EXPORT_RUNS_TOTAL = Counter(
    "moneybin_export_runs_total",
    "Export run outcomes.",
    ["subject_kind", "format", "destination_kind", "redaction_mode", "outcome"],
)

# Which kinds of report are run, and do they fail?
USER_REPORT_RUNS_TOTAL = Counter(
    "moneybin_user_report_runs_total",
    "Report runs by tier (builtin, extension or user) and outcome (ok or error).",
    ["tier", "outcome"],
)

# Which tools does the assistant use, and which are slow or fail?
MCP_TOOL_CALLS_TOTAL = Counter(
    "moneybin_mcp_tool_calls_total",
    "Total MCP tool invocations by tool name and outcome (success or failure)",
    ["tool_name", "outcome"],
)
MCP_TOOL_DURATION_SECONDS = Histogram(
    "moneybin_mcp_tool_duration_seconds",
    "Duration of MCP tool calls in seconds",
    ["tool_name"],
)

# Do sessions block each other for longer than the wait limit?
DB_WRITE_LOCK_TIMEOUT_TOTAL = Counter(
    "moneybin_db_write_lock_timeout_total",
    "Write-lock acquisitions that exhausted the timeout, by operation type.",
    ["operation_type"],
)

# The heading each metric prints under in `moneybin stats`, in this order. Keyed
# by the name `app.metrics` stores, which has no `_total` suffix. A stored name
# missing here belongs to a counter that was removed, and is not shown.
METRIC_DOMAINS: dict[str, str] = {
    "moneybin_import_records": "Import pipeline",
    "moneybin_import_duration_seconds": "Import pipeline",
    "moneybin_import_errors": "Import pipeline",
    "moneybin_sync_pull_outcomes": "Sync",
    "moneybin_sync_institution_errors": "Sync",
    "moneybin_sync_pull_duration_seconds": "Sync",
    "moneybin_sync_decryption_duration_seconds": "Sync",
    "moneybin_sync_decryption_outcomes": "Sync",
    "moneybin_sqlmesh_run_duration_seconds": "SQLMesh transforms",
    "moneybin_dedup_matches": "Deduplication",
    "moneybin_account_link_outcomes": "Account identity resolution",
    "moneybin_categorization_auto_rate": "Categorization",
    "moneybin_categorize_errors": "Categorization",
    "moneybin_export_runs": "Export delivery",
    "moneybin_user_report_runs": "User-created reports",
    "moneybin_mcp_tool_calls": "MCP server",
    "moneybin_mcp_tool_duration_seconds": "MCP server",
    "moneybin_db_write_lock_timeout": "Database",
}
