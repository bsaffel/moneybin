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
from numbers import Number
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
from moneybin.cli.render import build_rows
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
    same way without its digits, and ``last_four`` as its digits. A filter on a full number matches
    nothing; use ``moneybin accounts resolve <number>``. Every other column, in
    every schema, is shown as stored.

    Amounts use the accounting convention: negative = expense, positive = income.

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
        hint = (
            f"{STAND_IN_NOTE} To find an account by its number, run "
            "'moneybin accounts resolve <number>'."
        )
        envelope: ResponseEnvelope[Any] = build_envelope(
            data=result.records,
            sensitivity=tier_to_sensitivity(result.tier).value,
            total_count=result.total_count,
            returned_count=len(result.records),
            classes_returned=result.classes_returned,
            actions=[hint] if result.reads_stand_ins else None,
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
            typer.echo(f"💡 {hint}", err=True)
        if not result.columns:
            return
        numeric = tuple(
            column
            for column in result.columns
            if any(
                isinstance(record.get(column), Number)
                and not isinstance(record.get(column), bool)
                for record in result.records
            )
        )
        human = build_rows(
            result.columns,
            [
                tuple(record.get(column) for column in result.columns)
                for record in result.records
            ],
            numeric=numeric,
            # Dynamic SQL declares no column semantics, so an `int`/`Decimal`
            # numeric column is grouped by thousands the way a hand-authored
            # command would (rule 9): there is no per-column author judgement
            # here to protect from grouping, unlike a declared FX rate or
            # per-unit price.
            grouped=numeric,
            # SQL's cap returns `limit + 1` as a lower-bound sentinel, never
            # an exact total. Only frame an exact count when no continuation
            # exists; otherwise the visible --limit remedy is the truth.
            total_rows=(
                result.total_count
                if result.total_count <= len(result.records)
                else None
            ),
            has_more=result.total_count > len(result.records),
            terminal=get_terminal_policy(no_pager=no_pager),
        )
        emit_human_result(
            human,
            policy=get_terminal_policy(no_pager=no_pager),
            finite_read=True,
            no_pager=no_pager,
        )
