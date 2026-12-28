# Observability

> Status: implemented
> Dependencies: privacy-data-protection.md (defines what a log may contain)
> Scope: Logging consolidation, structured metrics, instrumentation API, CLI commands

## Overview

MoneyBin's observability system provides unified logging, metrics collection, and instrumentation through a single entry point. It consolidates the current dual-config logging mess into one Pydantic-based configuration, and adds `prometheus_client`-backed metrics with DuckDB persistence, recorded manually at each call site that matters.

### Design Principles

- **Developer/operator quality of life is first-class.** It should be trivially easy to add observability to any new operation.
- **Metrics and logs coexist.** They serve different purposes — metrics for aggregates/trends, logs for event-level detail.
- **PII never reaches logs.** Log statements leave it out; nothing filters a line after it is written.
- **Profile-bound.** All log files and metrics are scoped to the active profile.

## Architecture

| Path | Role |
|------|------|
| `src/moneybin/observability.py` | Public API: `setup_observability()`, `flush_metrics()` |
| `src/moneybin/logging/config.py` | `setup_logging()` implementation |
| `src/moneybin/logging/formatters.py` | `HumanFormatter`, `JSONFormatter` |
| `src/moneybin/metrics/registry.py` | Metric definitions (Counter, Histogram, Gauge) and their manual record sites |
| `src/moneybin/metrics/persistence.py` | `flush_to_duckdb()` |
| `src/moneybin/cli/commands/logs.py` | `moneybin logs` subcommands |
| `src/moneybin/cli/commands/stats.py` | `moneybin stats` |
| `src/moneybin/config.py` | `LoggingConfig` (Pydantic, on `MoneyBinSettings`) |

### Public API

```python
from moneybin.observability import setup_observability
```

Consumers never import from `moneybin.logging` directly. Metrics are recorded by importing the constant from `moneybin.metrics.registry` and calling it manually (`METRIC.labels(...).inc()` / `.observe()` / `.set()`) at the call site that matters — there is no generic instrumentation decorator.

Standard Python logging remains unchanged:

```python
import logging

logger = logging.getLogger(__name__)
```

## 1. Logging Consolidation

### Single Source of Truth

The Pydantic `LoggingConfig` on `MoneyBinSettings` is the only logging configuration. The existing `@dataclass LoggingConfig` in `src/moneybin/logging/config.py` and its `from_environment()` classmethod are deleted.

```python
class LoggingConfig(BaseModel):
    model_config = ConfigDict(frozen=True)

    level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_to_file: bool = True
    log_file_path: Path = Field(
        default=Path("logs/default/moneybin.log"),
        description="Base path for log files (profile directory derived from this)",
    )
    max_file_size_mb: int = Field(default=50, ge=1, le=1000)
    backup_count: int = Field(default=5, ge=1, le=50)
    format: Literal["human", "json"] = "human"
```

Env var override: `MONEYBIN_LOGGING__FORMAT=json`, etc.

### Deleted Code

- `LoggingConfig` dataclass in `logging/config.py`
- `from_environment()` classmethod
- `setup_dagster_logging()` — callers use `setup_observability(stream="sqlmesh")`
- `get_log_config_summary()` — replaced by `moneybin stats`
- Per-command `setup_logging()` calls in CLI command files — initialization moves to the single `main.py` callback

### Simplified Setup

```python
def setup_logging(stream: str = "cli", verbose: bool = False, profile: str | None = None) -> None:
```

Reads from `get_settings().logging` internally. No config objects passed around.

## 2. Log File Layout

All log files live under `~/.moneybin/logs/{profile}/` with name-first, date-second naming. Example contents:

- `cli_2026-04-20.log`
- `cli_2026-04-19.log`
- `mcp_2026-04-20.log`
- `sqlmesh_2026-04-20.log`

### Stream Routing

| Stream | File pattern | stderr | Notes |
|--------|-------------|--------|-------|
| `cli` | `cli_YYYY-MM-DD.log`, append | Always | All CLI commands for the day |
| `mcp` | `mcp_YYYY-MM-DD.log`, append | Always | File handler off by default for stdio transport; override with `MONEYBIN_LOGGING__MCP_FILE=true` |
| `sqlmesh` | `sqlmesh_YYYY-MM-DD.log`, append | Suppressed | SQLMesh output is noisy; file only |

### MCP Transport Detection

- **stdio** — stdin is not a TTY. File handler off by default (host captures stderr).
- **Local/HTTP** — stdin is a TTY or started via `moneybin mcp serve`. File handler on.

Override: `MONEYBIN_LOGGING__MCP_FILE=true` forces file logging in hosted mode.

### Profile Resolution

Derived from `MONEYBIN_PROFILE` env var or the database path. MCP server resolves profile the same way as CLI.

### Retention

Manual only. No automatic deletion or rotation.

```bash
moneybin logs --prune --older-than 30d            # Delete old logs
moneybin logs --prune --older-than 30d --dry-run  # Preview
```

## 3. Formatters

### HumanFormatter

Default format. Two variants:

- **CLI stderr:** `%(message)s` — minimal, no timestamp clutter
- **File / MCP stderr:** `%(asctime)s - %(name)s - %(levelname)s - %(message)s`

### JSONFormatter

One JSON object per line. Includes `timestamp`, `logger`, `level`, `message`, plus any `extra` dict fields. Activated by `MONEYBIN_LOGGING__FORMAT=json` config setting.

### Handler Assignment

| Handler | Formatter |
|---------|-----------|
| stderr (CLI) | Human (message-only) |
| stderr (MCP) | Human (full format) |
| File (all streams) | Human or JSON (per config) |

## 4. Metrics — Registry & Instrumentation

### Library

`prometheus_client` for in-process metric types (Counter, Histogram, Gauge). No HTTP exposition — DuckDB is the only sink.

### Which metrics exist

`src/moneybin/metrics/registry.py` is the only list. Each metric there answers a
question that would change what someone does next, and its comment names that
question. [The guide](../guides/observability.md#whats-tracked) shows them as a
table.

**A new metric must name its question.** Without one, write a log line. The
registry once held 155 metrics, because every spec had to add some and nothing
asked who would read them. On 2026-12-28 it was cut to 16 (MB-434). Other
implemented specs still name metrics from before the cut; they record what
shipped then, not what exists now.

### Instrumentation API

Every metric is recorded manually — a `Counter`/`Histogram`/`Gauge` constant
imported from `moneybin.metrics.registry` and called directly at the call
site that matters. There is no generic instrumentation decorator or context
manager; each metric family owns its own touchpoint (e.g. the MCP server
records `MCP_TOOL_CALLS_TOTAL` / `MCP_TOOL_DURATION_SECONDS` in
`ValidationErrorMiddleware.on_call_tool`, the sole place every tool call
passes through).

```python
from moneybin.metrics.registry import (
    CATEGORIZATION_AUTO_RATE,
    IMPORT_DURATION_SECONDS,
    IMPORT_RECORDS_TOTAL,
)

# Counter
IMPORT_RECORDS_TOTAL.labels(source_type="csv").inc()

# Gauge
CATEGORIZATION_AUTO_RATE.set(0.78)

# Histogram — call site owns the timing
import time

started = time.monotonic()
try:
    ingest_csv(path)
finally:
    IMPORT_DURATION_SECONDS.labels(source_type="csv").observe(
        time.monotonic() - started
    )
```

### Behavior

- Adding a new metric: define it in `registry.py` with the question it answers, give it a heading in `METRIC_DOMAINS`, then record it at the call site that matters.
- Manual recording keeps what gets counted, timed, and labeled a call-site decision, rather than a generic wrapper guessing at it. A touchpoint decides its own labels: MCP tool calls carry `tool_name` and `outcome`, import errors carry `source_type` and `error_type`.

## 5. Metrics Persistence

### Storage Table

```sql
CREATE TABLE app.metrics (
    metric_name VARCHAR NOT NULL,     -- e.g. 'moneybin_import_records'
    metric_type VARCHAR NOT NULL,     -- 'counter', 'histogram', 'gauge'
    labels JSON,                      -- {"source_type": "csv"}
    value DOUBLE NOT NULL,            -- counter/gauge value, or histogram sum
    bucket_bounds DOUBLE[],           -- histogram upper bounds (NULL for counter/gauge)
    bucket_counts BIGINT[],           -- histogram cumulative counts per bucket
    recorded_at TIMESTAMPTZ NOT NULL    -- snapshot timestamp
);
```

### Flush Strategy

- **Once per session, at the end** — an `atexit` handler on the CLI, and the
  database close on the MCP server. A second flush in one process does nothing,
  because `moneybin stats` adds the rows up.
- **Only after a write** — a session that opened no write connection saves
  nothing, so a read never takes the write lock to persist counters. Totals are
  therefore a lower bound.
- **Additive** — each flush appends one row per metric and label set, holding
  what that session recorded.

Nothing is loaded at startup. `moneybin stats` sums counters and durations
across sessions and shows a gauge's latest value. A gauge nothing has set is
`NaN` and is not saved.

## 6. MCP Server Strategy

The MCP server calls `setup_observability(stream="mcp")` at startup.

### Specifics

- Metrics flush when the server closes its database.
- Tool call instrumentation has one touchpoint and no per-tool opt-in:
  `ValidationErrorMiddleware.on_call_tool` (`src/moneybin/mcp/middleware.py`)
  wraps every `tools/call` request and records
  `moneybin_mcp_tool_calls_total` and `moneybin_mcp_tool_duration_seconds` in
  a `finally` block. A call counts as `failure` when it raises, is translated to
  a validation-error envelope, or returns an envelope whose `status` is
  `error`; otherwise as `success`.
  The `tool_name` label is the raw request name, except when it names no
  registered tool — that case is coalesced to a fixed `unknown` sentinel so a
  client cannot mint unbounded label cardinality by spraying garbage names.
- A call from an AI app connected over a network records its consent decision
  in the privacy log.

### What the AI Host Sees on stderr

```
2026-04-20 14:23:01 - moneybin.mcp - INFO - Server started, database: ~/.moneybin/data/default.db
2026-04-20 14:23:05 - moneybin.mcp - INFO - Tool reports called
2026-04-20 14:23:05 - moneybin.mcp - INFO - Tool response classified and masked
```

## 7. CLI Commands

### `moneybin logs`

```bash
moneybin logs --prune --older-than 30d            # Delete logs older than duration
moneybin logs --prune --older-than 30d --dry-run  # Preview what would be deleted
moneybin logs --print-path                        # Print log directory for current profile
moneybin logs cli                                 # Tail latest CLI log
moneybin logs mcp                                 # Tail latest MCP log
moneybin logs sqlmesh                             # Tail latest SQLMesh log
moneybin logs cli -f                              # Follow mode
```

### `moneybin stats`

```bash
moneybin stats                    # Totals over all sessions, all metrics
moneybin stats --since 7d        # Time-windowed view
moneybin stats --metric import   # Filter to a specific metric family
moneybin stats --output json     # Machine-readable for AI agents
```

### Example Output

```
$ moneybin stats
Metrics
Scope:    All recorded metrics
Recorded: 3 across 2 domains
Import pipeline
Import Records (source type: csv):          2 total
Import Duration Seconds (source type: csv): 0.29 s over 1 session
Categorization
Categorization Auto Rate: 0.86
```

Both commands respect active profile (`--profile` flag or `MONEYBIN_PROFILE`). Both support `--output json` for AI agent consumption. No interactive prompts.

## 8. Initialization

### Entry Point

```python
from moneybin.observability import setup_observability

# CLI (main.py callback — once, not per-command)
setup_observability(stream="cli", verbose=verbose, profile=profile)

# MCP server
setup_observability(stream="mcp", profile=profile)

# SQLMesh transform commands
setup_observability(stream="sqlmesh", profile=profile)
```

### What `setup_observability()` Does

1. Reads `get_settings().logging` for configuration
2. Calls `setup_logging()` — configures handlers and formatters for the given stream
3. For the CLI stream, registers the `atexit` metrics flush

## 9. Migration Path

### Existing Code Changes

| Current | After |
|---------|-------|
| `from moneybin.logging import setup_logging` | `from moneybin.observability import setup_observability` |
| `setup_logging(cli_mode=True)` per command | Single `setup_observability(stream="cli")` in `main.py` callback |
| `setup_dagster_logging()` | `setup_observability(stream="sqlmesh")` |
| `LoggingConfig.from_environment()` | Deleted — `get_settings().logging` |
| `get_log_config_summary()` | Deleted — `moneybin stats` |

### New Dependencies

- `prometheus_client` — metric types and in-process registry
