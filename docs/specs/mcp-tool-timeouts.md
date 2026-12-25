# Feature: MCP Tool Timeouts and Cancellation

## Status

implemented

## Goal

Guarantee every MCP tool call returns within a bounded wall-clock time with a structured error rather than hanging the client indefinitely. Timeouts must release the underlying DuckDB connection so subsequent calls aren't wedged behind a stale write lock.

## Background

A `import_inbox_sync` call hung the MoneyBin MCP server for 30+ minutes against a profile with five QBO files from one bank in the inbox. The client (Claude Code) had no way to recover — MCP tool calls are synchronous from the agent's perspective, so the agent blocked on a response that never arrived. Worse, the first interrupted call appears to have left a DuckDB transaction open, so the reconnected server's next call immediately deadlocked behind the orphaned write lock.

Reads and small writes at personal-finance scale finish in a few seconds. Rebuilding tables takes longer, because SQLMesh loads the whole project first: on a small synthetic profile, a refresh with nothing new took 23–30 seconds and rebuilding after one changed input took 8–24. A response that takes many minutes means the server is deadlocked or in a runaway loop, not doing legitimate work.

Related code: `src/moneybin/mcp/` (tool registration and dispatch), `src/moneybin/database.py` (DuckDB connection management).

## Requirements

1. Every MCP tool dispatch is wrapped in a hard wall-clock timeout. Default: **30 seconds**, configurable via `MoneyBinSettings`.
2. On timeout, the server attempts to interrupt the running DuckDB statement (`connection.interrupt()`) and force-close the connection, releasing any held write lock.
3. The client receives a structured timeout response — not a hang, not a transport error. The envelope follows the standard MCP tool response shape: `{summary, data: null, actions: [], error: {kind: "timed_out", tool: "<name>", elapsed_s: <float>, timeout_s: <float>}}`.
4. The server logs a single structured line per timeout including tool name, elapsed seconds, and configured cap. No PII or query payloads in the log.
5. The timeout path resets the active DuckDB connection so the next call can
   reopen cleanly. A synchronous body already running in a worker thread may
   continue to natural return; timeout is not transactional cancellation.
6. The configured cap defaults to 30 seconds. The decorator supports explicit,
   code-reviewed per-tool limits. Every tool that can rebuild tables gets 180
   seconds: `accounts_balance_assert`, `accounts_set`, `gsheet_disconnect`,
   `identity_links_decide`, `import_confirm`, `import_files`,
   `import_inbox_sync`, `import_revert`, `investments_lots_select`,
   `investments_record`, `investments_securities_set`, `profile_set`,
   `refresh_run`, `reviews_decide`, `sync_disconnect`, `sync_pull`,
   `system_audit_undo`, and `transactions_create`. So does `gsheet_connect`,
   which waits on Google. `export_run` and `exports_set` get 300 seconds. A
   per-tool limit is a floor: a higher configured cap wins. A test requires
   every new write tool to state whether it can start a rebuild.
7. Tools that already complete in well under the cap are unchanged in behavior; the timeout is invisible on the happy path.
8. **The cap bounds machine work, not human deliberation.** Time a call spends
   waiting on a confirmation prompt is excluded from it: the deadline pauses for
   the wait and resumes with its remaining budget intact
   (`decorator.excluded_from_tool_deadline`). Charging a human's reading time to
   a cap whose purpose is releasing a wedged DuckDB connection produced only a
   dead end — the elicitation was cancelled at the cap and the caller received
   `INFRA_TIMED_OUT` with no confirmation token, so there was no way to finish
   the operation. The exclusion is safe because no confirm-gated tool holds a
   DuckDB connection across its prompt; verify that still holds before adding a
   confirm to a tool that opens one first. The human wait has its own separate
   bound (below), after which the call refuses with
   `MUTATION_CONFIRMATION_DECLINED` and `reason: "timeout"`, minting no token.
   The token travels to the caller, so degrading an unanswered prompt into one
   hands the calling agent a key to its own unconfirmed operation — a client
   that rendered the prompt can render it again. The opaque-token path stays
   for clients that never declared elicitation support, which is the only case
   with no prompt to retry. Every bounded wait increments
   `moneybin_mcp_elicitations_total{site,outcome}` — both `answered` and
   `timeout`, because a miss count without the answers it is a fraction of
   cannot say whether the configured window is long enough.

## Data Model

No schema changes. Two configuration fields:

- `MoneyBinSettings.mcp.tool_timeout_seconds: float = 30.0` (env: `MONEYBIN_MCP__TOOL_TIMEOUT_SECONDS`). Validated to be `>=` the write-lock wait (`config.DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS`, the `get_database` `max_wait` default). A shorter cap would let a timed-out write tool's uncancellable thread-pool worker acquire the lock and commit after the caller already received the timeout envelope; requiring `timeout >= wait` guarantees the worker has stopped queuing by the time the caller gives up. See [`database-writer-coordination.md`](database-writer-coordination.md).
- `MoneyBinSettings.mcp.elicitation_wait_seconds: float = 120.0` (env: `MONEYBIN_MCP__ELICITATION_WAIT_SECONDS`). How long a confirmation prompt waits for a human before the call gives up on the prompt. Deliberately not derived from `tool_timeout_seconds`: some confirm sites run at the 30-second default, which is not a human-scale answer window, and raising those caps to suit a human would also hand a genuinely hung statement the same longer leash.

## Implementation Plan

### Files to Create

- `tests/moneybin/test_mcp/test_tool_timeouts.py` — unit + integration coverage for the timeout path.

### Files to Modify

- `src/moneybin/config.py` — add `tool_timeout_seconds` to the MCP settings group.
- `src/moneybin/mcp/decorator.py` — `@mcp_tool` wraps every registered tool handler with the timeout guard.
- `src/moneybin/protocol/envelope.py` — `ResponseEnvelope` / `build_error_envelope` carry the `kind`, `tool`, `elapsed_s`, `timeout_s` fields on the timeout path.
- `src/moneybin/database.py` — `interrupt_and_reset_database()` interrupts the active write connection on timeout; per-call connections from `get_database()` close in the context manager.

### Key Decisions

- **One configurable default with bounded overrides.** The 30-second setting
  covers ordinary calls. Tools that can rebuild tables and long-running
  connector workflows use 180 seconds in their decorators; overrides are code
  constants, not user-configurable registry sprawl. Raising the setting above a
  tool's own limit raises that tool too. Account classification changes and their
  reversals rebuild the models that read the setting, then run local matching
  and categorization. A second rebuild runs only if matching accepts or retires
  a decision. The explicit
  sync pull allows the broker's bounded synchronous retrieval before local ingestion and
  refresh; it does not guarantee arbitrary local processing finishes within 180
  seconds. Committed job/phase recovery remains available after a timeout.
- **Investment recording includes one synchronous rebuild per batch.**
  `investments_record` uses its 180-second budget for validation, the atomic Raw
  write, comparison-input bootstrap, planning, membership reconciliation, and
  the dependent SQLMesh rebuild. It returns current Golden IDs after that
  rebuild succeeds. A rebuild failure after commit reports saved events and
  directs recovery through transform refresh; recording the batch again can
  duplicate it. The budget bounds the complete workflow without changing the
  30-second default or guaranteeing arbitrary datasets finish within 180 seconds.
- **Cancellation must reach DuckDB.** Naive `asyncio.wait_for` cancels the future but leaves the worker thread running and the connection held. The dispatch layer must (a) hold a reference to the active `DuckDBPyConnection`, (b) call `interrupt()` on timeout, and (c) force-close the connection in a `finally` block so the lock is released even if `interrupt()` is a no-op for the current statement (e.g., mid-`COPY`).
- **Connection-per-call as the cleanup fallback.** Each tool dispatch acquires a fresh connection from the connection manager. On timeout, that connection is closed, which aborts the transaction and releases the lock. Long-lived shared connections are not used in the MCP path.
- **Worker-thread limitation is explicit.** `asyncio.timeout()` returns the
  envelope and resets the connection, but cannot kill a synchronous Python
  worker thread. That body can finish after the client receives the timeout.
  Non-idempotent work that approaches its cap still needs decomposition;
  background-job semantics remain out of scope.
- **Logging stays low-cardinality.** Log tool name, elapsed seconds, configured cap. Do not log arguments — they may contain account IDs, search strings, or other sensitive context.

```mermaid
sequenceDiagram
    participant Client as MCP Client
    participant Dispatch as Tool Dispatch
    participant Conn as DuckDB Connection
    participant Tool as Tool Handler

    Client->>Dispatch: call_tool(name, args)
    Dispatch->>Conn: acquire()
    Dispatch->>Tool: run with 30s deadline
    alt Completes within cap
        Tool-->>Dispatch: result
        Dispatch->>Conn: release()
        Dispatch-->>Client: {summary, data, actions}
    else Exceeds cap
        Dispatch->>Conn: interrupt() + force_close()
        Dispatch->>Tool: cancel()
        Dispatch-->>Client: {error: timed_out, elapsed_s, ...}
    end
```

## CLI Interface

No CLI changes. The new settings field is reachable via the standard `MONEYBIN_MCP__TOOL_TIMEOUT_SECONDS` env var.

## MCP Interface

No new tools. The error envelope gains a structured `error` object on the timeout path:

```json
{
  "summary": null,
  "data": null,
  "actions": [],
  "error": {
    "kind": "timed_out",
    "tool": "import_inbox_sync",
    "elapsed_s": 180.0,
    "timeout_s": 180.0
  }
}
```

Existing tools that return `error: null` on success are unaffected.

## Testing Strategy

- **Unit**: a fake tool handler that sleeps 60s returns the structured timeout envelope within ~30s wall-clock.
- **Unit**: a fake tool handler that holds a DuckDB connection and runs a long query — verify `interrupt()` is called and the connection is closed on timeout.
- **Integration**: two back-to-back calls where the first times out — the second must succeed against the same profile (proves the lock was released).
- **Regression**: existing fast tools (e.g., `accounts`, `reports(report_id="core:spending_trend", parameters={...})`) complete unchanged and well under the cap on the standard test fixture.

## Synthetic Data Requirements

None. The timeout mechanism is data-agnostic; existing test fixtures are sufficient.

## Dependencies

- DuckDB Python API: `connection.interrupt()` (already available, no version bump).
- Python `asyncio.wait_for` (stdlib).
- No new third-party packages.

## Out of Scope

- User-configurable timeout policies or dynamic per-request overrides. The
  shipped decorator-level 180-second overrides are part of the current bounded
  contract.
- Background continuation or deferred-job semantics. No such MCP capability is
  registered today. If a future operation legitimately needs longer than the
  cap, its workflow remains unnamed until an explicit admission record is
  accepted into the bounded standard registry; that later design must define
  cancellation, progress, result retention, and privacy together.
- Streaming progress updates from long-running tools.
- Decomposing `import_inbox_sync` into per-file calls. The timeout will surface that this tool needs redesign; the redesign itself is a separate spec.
- Recovery from corrupted on-disk state caused by an unclean DuckDB shutdown. The contract is "release the lock" not "guarantee transactional consistency under SIGKILL."
- Client-side MCP request timeouts (e.g., Claude Code's per-call deadline). Those live in the client and vary across MCP hosts. This spec ensures the server always responds within the cap so a client-side timeout isn't load-bearing for correctness.
