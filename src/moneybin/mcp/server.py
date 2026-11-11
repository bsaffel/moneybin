"""MCP server definition with DuckDB connection management.

This module creates the FastMCP server instance. Each tool call opens a
short-lived ``Database`` connection via ``get_database()`` and closes it
when done. There is no long-lived singleton held by the server.

Documentation: https://modelcontextprotocol.github.io/python-sdk/
"""

from __future__ import annotations

import logging
import textwrap
import time
from pathlib import Path
from weakref import WeakSet

from fastmcp import FastMCP

from moneybin.mcp.middleware import ValidationErrorMiddleware
from moneybin.tables import TableRef

logger = logging.getLogger(__name__)


# Global server instance — tools/resources/prompts register against this
mcp = FastMCP(
    "MoneyBin",
    instructions=textwrap.dedent(
        """\
        MoneyBin is a local-first personal finance platform. All data lives in DuckDB on the user's machine.

        Standard tools cover system, profile, reports, accounts, investments, transactions, reviews, taxonomy, import, sync, gsheet, exports, privacy, refresh, and sql. Names use domain_<sub>_verb with the verb last.

        Call system_status first to inspect available data, freshness, review queues, and whether derived core.* tables need refresh_run; its overview.build names the version and commit this server is running, so cite it before concluding that live behavior contradicts the code, because a long-lived process can predate the checkout. Call reports() without a report_id to discover registered analytics, then pass a stable report_id and parameters to run one. sql_query is the privacy-safe read-only SQL escape hatch; use sql_schema for its curated schema.

        Every tool returns {status, summary, data, actions}. status is 'ok' or 'error' — check it before reading data, because a refused mutation reports 'error' and changed nothing; a failure also carries error, and sometimes recovery_actions you can execute directly. Prefer batch tools; list parameters are capped per call, and summary.has_more plus actions explain continuation.

        Money amounts are JSON numbers. summary.display_currency names the currency of the rows in that response when they all share one; it is null when they span more than one currency or the currency is unknown, and each row's own currency_code is then the authority. It describes the returned rows only — when summary.has_more is true, later pages may carry other currencies. Never add amounts whose currency_code differs; pass display_currency to reports() to price its rows into one currency instead, which defaults to the currency the user treats as home. Refresh gathers stored provider pairs for the home currency and any display targets declared through profile_set(display_currency_targets=["EUR"]), so a read target has offline evidence without changing accounting. Each priced row also carries original_currency_code, naming which entry in summary.applied_rates converted it, and it is present on every priced row. summary.home_currency names the home currency actually priced into a home-basis column on that response — the net-worth reports carry such columns, like net_worth_home — and is absent when no conversion put a value in one, so read it as the second unit on a response that carries two. A report whose rows lack a single currency and a single date to price from cannot be priced, and says why in summary.degraded_reason. The accounting convention is negative = expense, positive = income; transfers are exempt.

        Privacy tiers are low, medium, high, and critical and are logged per call. Critical account and routing fields remain masked; all other declared fields — including amounts, descriptions, and dates — reach the model provider as-is. The raw and prep schemas that sql_query also reads are largely undeclared; masking there falls back to a value-shape scan, and sql_query's own description states what that scan does and does not catch. Consent is enforced for one flow today: PDF statement content reaches you only after the person consents (see import_preview and import_files). The consent ledger records other categories, but global consent enforcement and automatic degraded responses are deferred.

        Destructive branches require explicit payload-bound confirmation. Inspect mutations with system_audit and recover supported app.* changes with system_audit_undo(operation_id).
        """
    ),
    # mask_error_details wraps unclassified exceptions in a generic ToolError.
    # Classified domain exceptions are caught by mcp_tool and returned as error
    # envelopes before reaching this boundary.
    mask_error_details=True,
)

# Convert pydantic ValidationError on tool-arg binding into a friendly
# response envelope so agents see "Accepted parameters: ..." instead of a
# raw pydantic_core stack-string. Tool body code never sees the bad call.
mcp.add_middleware(ValidationErrorMiddleware(server=mcp))


_tools_registered = False
_registered_servers: WeakSet[FastMCP] = WeakSet()

# Longest a starting server waits for another server's schema heal on the same
# profile. Must stay under the MCP host's initialize timeout: the MCP TypeScript
# SDK's default request timeout, which Claude Desktop uses, is 60 s. Deliberately
# not a setting, for the reason the 10 s write-lock ceiling isn't one
# (database-writer-coordination.md): the bound comes from the host's protocol
# timeout rather than from anything a user tunes, so a host shipping a shorter
# one is a change to this line, not a knob to turn.
_PEER_HEAL_WAIT_SECONDS = 45.0
_PEER_HEAL_POLL_SECONDS = 0.5


def get_db_path() -> Path:
    """Get the path to the DuckDB database file."""
    from moneybin.database import get_settings

    return get_settings().database.path


def table_exists(table: TableRef) -> bool:
    """Check if a table exists in the database.

    Args:
        table: Table reference to check.

    Returns:
        True if the table exists.
    """
    from moneybin.database import get_database

    try:
        with get_database(read_only=True) as db:
            result = db.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = ? AND table_name = ?
                """,
                [table.schema, table.name],
            ).fetchone()
            return bool(result and result[0] > 0)
    except Exception:
        return False


def init_db() -> None:
    """Register MCP tools."""
    register_core_tools()


def _peer_heal_running(db_path: Path) -> bool:
    """Whether another process holds the write lock for a schema heal."""
    from moneybin.db_lock import live_writer

    writer = live_writer(db_path)
    return writer is not None and writer["operation_type"] == "transform_apply"


def _wait_out_peer_heal(db_path: Path, deadline: float) -> bool:
    """Poll until no peer heal holds the lock; False if ``deadline`` passes first."""
    waiting = False
    while _peer_heal_running(db_path):
        if not waiting:
            logger.info(
                "Another MoneyBin process is updating this profile's database "
                "schema; waiting for it to finish."
            )
            waiting = True
        if time.monotonic() >= deadline:
            return False
        time.sleep(_PEER_HEAL_POLL_SECONDS)
    return True


def check_schema_at_boot() -> None:
    """Verify core.* materialized tables aren't stale vs. EXPECTED_CORE_COLUMNS.

    Drift detected on a read-only check triggers one synchronous
    ``TransformService.apply()`` self-heal attempt before raising. The MCP
    refresh_run tool is the intended recovery path but lives inside this
    server, so users hitting drift on reconnect would otherwise be stuck
    behind a chicken-and-egg: the server can't boot to expose the fix.
    Re-verifies with a fresh read-only connection after the heal; raises
    SchemaDriftError only if drift persists.

    MCP hosts routinely start several servers on one profile at once, and a
    heal holds the database read-write, which blocks the others' reads too.
    A server that finds another one healing waits for it (up to
    ``_PEER_HEAL_WAIT_SECONDS``) and re-checks instead of failing at the
    default lock wait — the peer's heal usually leaves nothing to fix. Any
    other lock holder still fails at the default wait.
    """
    from moneybin.database import DatabaseLockError

    db_path = get_db_path()
    deadline = time.monotonic() + _PEER_HEAL_WAIT_SECONDS
    while True:
        if not _wait_out_peer_heal(db_path, deadline):
            raise DatabaseLockError(
                "Another MoneyBin process was still updating the database "
                f"schema after {_PEER_HEAL_WAIT_SECONDS:.0f}s. Retry once it "
                "finishes; run 'moneybin db ps' for details."
            )
        try:
            _check_and_heal_schema()
            return
        except DatabaseLockError:
            # A heal that started after the wait above blocked this open; loop
            # back to wait it out. Any other holder fails fast.
            if not _peer_heal_running(db_path):
                raise


def _check_and_heal_schema() -> None:
    """One drift check, plus a self-heal and re-verify when drift is found."""
    from moneybin.database import (
        DatabaseNotInitializedError,
        SchemaDriftError,
        check_core_schema_drift,
        get_database,
    )

    try:
        with get_database(read_only=True) as db:
            drift = check_core_schema_drift(db)
    except DatabaseNotInitializedError:
        # No DB yet means no drift to check. moneybin mcp serve already
        # surfaces a clean error for this case via classify_user_error.
        return
    if not drift:
        return

    from moneybin.orchestration.refresh import refresh

    logger.info(
        f"Stale snapshots detected for {sorted(drift)}; running transform apply "
        "to self-heal. This can take a minute after an upgrade."
    )
    # Plain apply (no restate_models): a regular SQLMesh plan picks up
    # model-fingerprint changes, which is exactly the production drift
    # trigger (code extends a core model; existing snapshot lacks the new
    # columns). SQLMesh's restatement mode explicitly ignores local file
    # changes (see sqlmesh.core.context.Context.plan_builder
    # `always_include_local_changes` docstring), so it would no-op against
    # the very drift we need to fix.
    with get_database(read_only=False, operation_type="transform_apply") as db:
        result = refresh(db, steps=["transform"], actor="mcp:schema_self_heal")
    if not result.applied:
        failure = result.error or next(
            (f"{stage.step}: {stage.error}" for stage in result.stages if stage.error),
            "transform did not run",
        )
        raise SchemaDriftError(f"Auto-heal failed: {failure}")
    logger.info("Schema self-heal completed")

    with get_database(read_only=True) as db:
        post_heal_drift = check_core_schema_drift(db)
    if post_heal_drift:
        tables = ", ".join(sorted(post_heal_drift))
        logger.error(f"Schema drift persists after auto-heal: {tables}")
        raise SchemaDriftError(
            f"Stale materialized snapshots persist after auto-heal: {tables}"
        )


def purge_expired_import_previews_at_boot() -> int:
    """Delete expired staged-import bytes when a configured MCP server starts."""
    from datetime import UTC, datetime

    from moneybin.database import DatabaseNotInitializedError, get_database
    from moneybin.repositories.import_previews_repo import ImportPreviewsRepo

    now = datetime.now(UTC)
    try:
        with get_database(read_only=True) as db:
            if not ImportPreviewsRepo(db).has_expired_or_orphaned(now=now):
                return 0
        with get_database(read_only=False, require_existing=True) as db:
            purged = ImportPreviewsRepo(db).purge_expired(
                now=now,
                actor="system",
            )
    except DatabaseNotInitializedError:
        return 0
    if purged:
        logger.info(f"Purged {purged} expired import preview snapshots at startup")
    return purged


def close_db() -> None:
    """Flush metrics on session close — flush_metrics() no-ops for read-only sessions."""
    from moneybin.observability import flush_metrics

    flush_metrics()
    try:
        logger.info("MCP session closing")
    except ValueError:
        pass  # stderr already closed during MCP stdio shutdown


def register_core_tools(server: FastMCP | None = None) -> None:
    """Register all MCP tools.

    Full registered surface is visible at connect — client-driven progressive
    disclosure was retired 2026-05-17 (see docs/specs/mcp-architecture.md §3).
    The ``@mcp_tool(domain=...)`` tag remains metadata for client grouping.

    Idempotent — safe to call multiple times within a process.
    """
    global _tools_registered
    target = server if server is not None else mcp
    if (target is mcp and _tools_registered) or (
        target is not mcp and target in _registered_servers
    ):
        return

    from moneybin.mcp.prompts import register_prompts
    from moneybin.mcp.tools.accounts import register_accounts_tools
    from moneybin.mcp.tools.curation import register_curation_tools
    from moneybin.mcp.tools.exports import register_export_tools
    from moneybin.mcp.tools.gsheet import register_gsheet_tools
    from moneybin.mcp.tools.import_tools import register_import_tools
    from moneybin.mcp.tools.investments import register_investments_tools
    from moneybin.mcp.tools.privacy import register_privacy_tools
    from moneybin.mcp.tools.profile import register_profile_tools
    from moneybin.mcp.tools.refresh import register_refresh_tools
    from moneybin.mcp.tools.reports import register_reports_tools
    from moneybin.mcp.tools.reviews import register_review_tools
    from moneybin.mcp.tools.sql import register_sql_tools
    from moneybin.mcp.tools.sync import register_sync_tools
    from moneybin.mcp.tools.system import register_system_tools
    from moneybin.mcp.tools.taxonomy import register_taxonomy_tools
    from moneybin.mcp.tools.transactions import register_transactions_tools
    from moneybin.mcp.tools.transactions_categorize import (
        register_transactions_categorize_tools,
    )
    from moneybin.mcp.tools.transactions_categorize_assist import (
        register_transactions_categorize_assist_tools,
    )
    # Budget and transform tools are intentionally NOT registered today —
    # ``budget-tracking.md`` is ``draft`` (today's ``budget_set`` is a partial
    # slice of the planned set/status/delete + rollovers feature). Transform
    # tools are CLI-accessible operator territory (category 2 per
    # mcp.md). Per ``.claude/rules/mcp.md`` "Surface change
    # discipline" they re-register when their backing spec reaches
    # ``in-progress`` or ``implemented``. The transform implementation stays
    # in place as a CLI-oriented building block; the partial budget MCP adapter
    # is removed until the complete lifecycle contract is admitted. Tax tools
    # (``tax_w2``) have been removed entirely — the W-2 PDF extraction pipeline
    # was cut; tax data ingestion will be re-designed. See ``moneybin-mcp.md``
    # §17 "Dependency tracker".

    register_system_tools(target)
    register_profile_tools(target)
    register_reports_tools(target)
    register_accounts_tools(target)
    register_investments_tools(target)
    register_transactions_tools(target)
    register_transactions_categorize_tools(target)
    register_transactions_categorize_assist_tools(target)
    register_curation_tools(target)
    register_review_tools(target)
    register_taxonomy_tools(target)
    register_import_tools(target)
    register_sync_tools(target)
    register_export_tools(target)
    register_prompts(target)

    register_gsheet_tools(target)
    register_privacy_tools(target)
    register_refresh_tools(target)
    register_sql_tools(target)

    logger.info("Registered MCP tools — full surface visible at connect")
    _registered_servers.add(target)
    if target is mcp:
        _tools_registered = True
