"""moneybin sql — ad-hoc SQL with account numbers hidden.

The agent/operator path for ad-hoc SQL that runs through the SAME privacy
enforcement as the ``sql_query`` MCP tool: read-only gate, allowlisted-schema
restriction, and views that hide account numbers before the query runs. Contrast
with ``moneybin db query`` / ``db shell`` / ``db ui``, which are raw,
unmasked direct-DB access (they emit an operator-bypass banner pointing
here).
"""

from __future__ import annotations

import logging
from typing import Any

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    json_fields_option,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_rows, infer_columns
from moneybin.cli.utils import get_terminal_policy, handle_cli_errors
from moneybin.database import get_database
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope

logger = logging.getLogger(__name__)

app = typer.Typer(
    no_args_is_help=True,
    help="Ad-hoc SQL with account numbers hidden.",
)


@app.callback()
def _sql_group() -> None:  # pyright: ignore[reportUnusedFunction]  # Typer keeps the reference
    """Ad-hoc SQL with account numbers hidden.

    A group callback keeps ``query`` an explicit subcommand — without it Typer
    collapses a single-command group, which would change the invocation to
    ``moneybin sql`` and break the ``moneybin sql query`` contract.
    """


@app.command("query")
def sql_query_command(
    query: str = typer.Argument(..., help="SQL query to execute (read-only)."),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # query emits result rows, not chatter
    json_fields: str | None = json_fields_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Execute a read-only SQL query with privacy enforcement.

    The privacy-safe counterpart to ``moneybin db query``: only SELECT, WITH,
    DESCRIBE, and SHOW are allowed (PRAGMA and EXPLAIN are not), limited to the
    ``core``, ``app``, ``reports``, ``raw``, and ``prep`` schemas — DESCRIBE is
    held to that same schema limit, so a catalog statement cannot inspect a table
    the data path won't read. Account and routing numbers are hidden before the
    query runs, as in the ``sql_query`` MCP tool: an account number reads as a
    stand-in (****5678~a3b54a21) that changes on every run, a routing number the
    same way without its digits, and ``last_four`` as its digits. A filter on a
    full number matches nothing; use ``moneybin accounts resolve <number>``. Every other column, in
    every schema, is shown as stored.

    Amounts use the accounting convention: negative = expense, positive = income.

    One run returns at most 1,000 rows by default (``mcp.max_rows``). To read
    them all, add ORDER BY a unique column, run it from the start, then raise
    OFFSET by 1000 each run. To export every row, use ``moneybin export bundle``,
    or save the query with ``moneybin reports create`` and run
    ``moneybin export report``.

    ``--json-fields`` filters ``--output json`` to a subset of the SELECT list's
    column names (the available fields depend on the query).
    """
    # Deferred: execute_sql_query pulls in sqlglot (a SQL parser); keep it off
    # the CLI cold-start path per .claude/rules/cli.md "Cold-Start Hygiene".
    from moneybin.privacy.sensitivity import (
        get_max_rows,
        tier_to_sensitivity,
    )
    from moneybin.privacy.sql_query import (
        STAND_IN_NOTE,
        allow_pdf_rows,
        display_classes,
        execute_sql_query,
    )

    # render_or_json stays inside handle_cli_errors so a rendering/serialization
    # failure (e.g. an unusual DuckDB column type) surfaces as a clean CLI error
    # envelope, not an unhandled traceback.
    with handle_cli_errors(cli_actor="sql_query"):
        with get_database(read_only=True) as db:
            result = execute_sql_query(
                db, query, max_rows=get_max_rows(), pdf_row_gate=allow_pdf_rows
            )
            classes = (
                {}
                if output == OutputFormat.JSON
                else display_classes(db, query, result.columns)
            )
        hint = (
            f"{STAND_IN_NOTE} To find an account by its number, run "
            "'moneybin accounts resolve <number>'."
        )
        shown = len(result.records)
        # "From the start": an unsorted first page is not the first sorted page,
        # so continuing from it would skip rows.
        next_page = (
            f"{shown:,} rows shown, more exist; page with ORDER BY a unique column "
            f"from the start, raising OFFSET by {shown} each run"
        )
        envelope: ResponseEnvelope[Any] = build_envelope(
            data=result.records,
            sensitivity=tier_to_sensitivity(result.tier).value,
            total_count=result.total_count,
            returned_count=shown,
            classes_returned=result.classes_returned,
            actions=[
                *([next_page] if result.truncated else []),
                *([hint] if result.reads_stand_ins else []),
            ],
        )

        render_or_json(
            envelope,
            output,
            json_fields=json_fields,
            cli_actor="sql_query",
            classes_returned=result.classes_returned,
        )
        if output == OutputFormat.JSON:
            return
        if result.reads_stand_ins and not quiet:
            typer.echo(f"{get_terminal_policy().symbols.action} {hint}", err=True)
        if not result.columns:
            return
        inferred = infer_columns(result.columns, result.records, classes)
        human = build_rows(
            result.columns,
            [
                tuple(record.get(column) for column in result.columns)
                for record in result.records
            ],
            money=inferred.money,
            numeric=inferred.numeric,
            grouped=inferred.grouped,
            framing=(
                (next_page, *inferred.framing) if result.truncated else inferred.framing
            ),
            # The cap reports `limit + 1` as a lower bound, never an exact total.
            total_rows=None if result.truncated else result.total_count,
            terminal=get_terminal_policy(no_pager=no_pager),
        )
        emit_human_result(
            human,
            policy=get_terminal_policy(no_pager=no_pager),
            finite_read=True,
            no_pager=no_pager,
        )
