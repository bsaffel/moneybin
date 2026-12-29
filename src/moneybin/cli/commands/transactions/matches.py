"""Match review and management commands."""

import logging
from typing import Never

import duckdb as duckdb_mod
import typer

from moneybin import error_codes
from moneybin.adapters.refresh_adapters import refresh_envelope
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    output_option,
    render_or_json,
)
from moneybin.cli.render import (
    build_summary,
    compose_human_result,
)
from moneybin.cli.utils import (
    abort_cli_error,
    get_terminal_policy,
    handle_cli_errors,
    warn_match_decisions_committed,
    warn_transfers_retired,
)
from moneybin.database import get_database
from moneybin.errors import UserError, exception_origin
from moneybin.matching.engine import MatchResult, MatchRunError
from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
from moneybin.orchestration.refresh import RefreshResult
from moneybin.privacy.payloads.system import RefreshRunPayload
from moneybin.privacy.payloads.transactions import MatchUndoPayload
from moneybin.protocol.envelope import build_envelope
from moneybin.services.matching_service import PENDING_MATCHES_HINT, MatchingService
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.refresh_outcome import StageOutcome
from moneybin.tables import INT_TRANSACTIONS_UNIONED

app = typer.Typer(
    help="Review and manage transaction matches (dedup, transfers)",
    no_args_is_help=True,
)
logger = logging.getLogger(__name__)


def _emit_match_receipt(title: str, summary: str, *, pending: bool = False) -> None:
    """Present a completed matching operation independently of logging."""
    emit_human_result(
        compose_human_result(
            [build_summary([("Result", summary)], title=title)],
            disclosures=(PENDING_MATCHES_HINT,) if pending else (),
        ),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


def _render_match_run(result: MatchResult, output: OutputFormat, *, title: str) -> None:
    """Render one matching run; JSON has the fields ``refresh_run`` returns."""
    data = refresh_envelope(
        RefreshResult(
            applied=False,
            duration_seconds=None,
            transfers_retired=result.transfers_retired,
            stages=(StageOutcome(step="match", ran=True, counts=result.stage_counts),),
        ),
        requested=frozenset({"match"}),
    ).data
    # The refresh envelope's own next steps name AI tools, not commands.
    actions = [PENDING_MATCHES_HINT] if result.has_pending else []
    render_or_json(build_envelope(data=data, actions=actions), output)
    if output == OutputFormat.TEXT:
        _emit_match_receipt(title, result.summary(), pending=result.has_pending)
    # Whatever the tiers found: "No new matches found" is the very case where a
    # silent retirement reads as "nothing changed".
    warn_transfers_retired(result.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)


def _abort_no_transforms(output: OutputFormat) -> Never:
    abort_cli_error(
        UserError(
            "No transaction data available — run 'moneybin transform apply' first",
            code=error_codes.INFRA_SETUP_REQUIRED,
        ),
        output=output,
        exit_code=1,
        payload_type=RefreshRunPayload,
    )


def _emit_cancelled_receipt(action: str, saved_state: str) -> None:
    """Make an interactive cancellation a visible successful outcome."""
    emit_human_result(
        compose_human_result([
            build_summary([("Saved state", saved_state)], title=f"{action} cancelled")
        ]),
        policy=get_terminal_policy(),
        finite_read=False,
        receipt=True,
    )


@app.command("run")
def matches_run(
    skip_transform: bool = typer.Option(
        False,
        "--skip-transform",
        help="Skip rebuilding the reports the accepted matches feed",
    ),
    auto_accept_transfers: bool = typer.Option(
        False,
        "--auto-accept-transfers",
        help="Auto-accept transfer matches (skip interactive review)",
    ),
    output: OutputFormat = output_option,
) -> None:
    """Run matcher against existing transactions."""
    try:
        with handle_cli_errors(payload_type=RefreshRunPayload):
            with get_database(read_only=False) as db:
                try:
                    result = MatchingService(db).run(
                        auto_accept_transfers=auto_accept_transfers,
                        actor="cli",
                        restate=not skip_transform,
                    )
                except MatchRunError as exc:
                    # The decisions and the reversals both committed before
                    # whatever failed; this exception is the last thing that
                    # knows either count. Warn, then re-raise so the failure
                    # keeps its own presentation — `classify_user_error`
                    # answers this type with a message that withholds the
                    # cause, which is why the frames are logged here.
                    warn_match_decisions_committed(exc.partial)
                    warn_transfers_retired(
                        exc.partial.transfers_retired, cause=RETIRED_SIDES_COLLAPSED
                    )
                    logger.error(
                        f"Matching failed during 'matches run' at "
                        f"{exception_origin(exc.__cause__ or exc)}"
                    )
                    raise
                _render_match_run(result, output, title="Matching complete")

    except duckdb_mod.CatalogException:
        _abort_no_transforms(output)


@app.command("undo")
def matches_undo(
    match_id: str = typer.Argument(..., help="Match ID to reverse"),
    yes: bool = typer.Option(False, "--yes", "-y", help="Skip confirmation"),
    output: OutputFormat = output_option,
) -> None:
    """Reverse a match decision."""
    if not yes:
        if not get_terminal_policy().interactive:
            abort_cli_error(
                UserError(
                    "Undo requires explicit confirmation. Re-run with --yes.",
                    code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                ),
                output=output,
                exit_code=2,
                payload_type=MatchUndoPayload,
            )
        confirmed = typer.confirm(f"Undo match {match_id}?")
        if not confirmed:
            _emit_cancelled_receipt("Undo", "No match decision changed")
            raise typer.Exit(0)

    with handle_cli_errors(payload_type=MatchUndoPayload):
        with get_database(read_only=False) as db:
            MatchingService(db).undo(match_id, reversed_by="user", actor="cli")
        operation_id = current_operation_id()
    render_or_json(
        build_envelope(
            data=MatchUndoPayload(
                match_id=match_id, status="reversed", undo_operation_id=operation_id
            ),
            actions=[f"Undo with: moneybin system audit undo {operation_id}"],
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    _emit_match_receipt("Match reversed", f"Reversed match {match_id}")


@app.command("backfill")
def matches_backfill(
    skip_transform: bool = typer.Option(
        False,
        "--skip-transform",
        help="Skip rebuilding the reports the accepted matches feed",
    ),
    auto_accept_transfers: bool = typer.Option(
        False,
        "--auto-accept-transfers",
        help="Auto-accept transfer matches (skip interactive review)",
    ),
    output: OutputFormat = output_option,
) -> None:
    """One-time scan of all existing transactions for latent duplicates."""
    try:
        with handle_cli_errors(payload_type=RefreshRunPayload):
            with get_database(read_only=False) as db:
                count = db.execute(
                    f"SELECT COUNT(*) FROM {INT_TRANSACTIONS_UNIONED.full_name}"  # noqa: S608  # TableRef constant
                ).fetchone()
                total = count[0] if count else 0
                from moneybin.cli.progress import operation_progress
                from moneybin.progress import ProgressEvent

                try:
                    with operation_progress(get_terminal_policy()) as report:
                        report(
                            ProgressEvent(f"Scanning {total:,} existing transactions")
                        )
                        result = MatchingService(db).run(
                            auto_accept_transfers=auto_accept_transfers,
                            actor="cli",
                            restate=not skip_transform,
                        )
                except MatchRunError as exc:
                    # Same guard as `run` above, repeated rather than shared:
                    # the two commands own their own summaries, and a helper
                    # here would hide which one lost the disclosure.
                    warn_match_decisions_committed(exc.partial)
                    warn_transfers_retired(
                        exc.partial.transfers_retired, cause=RETIRED_SIDES_COLLAPSED
                    )
                    logger.error(
                        f"Matching failed during 'matches backfill' at "
                        f"{exception_origin(exc.__cause__ or exc)}"
                    )
                    raise

                _render_match_run(result, output, title="Matching backfill complete")

    except duckdb_mod.CatalogException:
        _abort_no_transforms(output)
