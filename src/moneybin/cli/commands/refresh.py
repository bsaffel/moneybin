"""Refresh command for MoneyBin CLI.

CLI peer of the ``refresh_run`` MCP tool. Runs the post-load refresh
pipeline (gsheet pull → matching → SQLMesh apply → categorization → identity
backfill → exchange-rate gather) via ``moneybin.orchestration.refresh.refresh()``.
Idempotent — safe to retry after a failure.
"""

import logging
from enum import StrEnum

import typer

from moneybin import error_codes
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    output_option,
    quiet_option,
)
from moneybin.cli.progress import operation_progress
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    emit_json_failure,
    get_terminal_policy,
    handle_cli_errors,
    warn_refresh_steps,
    warn_transfers_retired,
)
from moneybin.errors import UserError
from moneybin.matching.reconciliation import RETIRED_SIDES_COLLAPSED
from moneybin.services.refresh_outcome import StageOutcome

logger = logging.getLogger(__name__)

# One phrase per step, in that step's own vocabulary. A shared template would
# have to call every step's numbers the same thing, and they are not the same
# thing — "12 bound" and "12 rows" answer different questions.
_STAGE_LABELS: dict[str, str] = {
    "gsheet": "Sheets",
    "match": "Matching",
    "investment_match": "Investment matching",
    "transform": "Transforms",
    "categorize": "Categorization",
    "identity": "Identity",
    "rates": "Rates",
}


def _render_refresh_receipt(
    result: object, *, partial: bool, retry_steps: list[str], transform_blocked: bool
) -> None:
    """Render the pipeline's factual outcome after progress has cleaned up."""
    from moneybin.orchestration.refresh import RefreshResult

    terminal = get_terminal_policy()
    refresh_result = result
    if not isinstance(refresh_result, RefreshResult):
        raise TypeError("refresh receipt requires RefreshResult")
    investment_stage = refresh_result.stage("investment_match")
    if transform_blocked:
        title = f"{terminal.symbols.failure} Refresh failed"
        outcome = f"Investment planning prevented transform: {investment_stage.error if investment_stage else None}"
    elif refresh_result.error is not None:
        title = f"{terminal.symbols.failure} Refresh failed"
        outcome = f"Failed: {refresh_result.error}"
    elif partial:
        title = f"{terminal.symbols.attention} Refresh partially completed"
        outcome = "Requested steps completed with incomplete best-effort results"
    else:
        title = f"{terminal.symbols.success} Refresh complete"
        outcome = "Requested refresh steps completed"
    pairs = [("Outcome", outcome)]
    if partial:
        pairs.append((
            "State",
            "Completed stages remain available; failed requested results may be stale.",
        ))
    if refresh_result.stages:
        pairs.extend(
            (stage.step, _stage_summary(stage).strip())
            for stage in refresh_result.stages
        )
    if transform_blocked:
        pairs.append(("transform", "Transforms: skipped (investment planning failed)"))
    if refresh_result.error is not None:
        pairs.append((
            "Recovery",
            "Run `moneybin transform status` to inspect derived data.",
        ))
    elif retry_steps:
        pairs.append((
            "Recovery",
            "Re-run "
            + ", ".join(f"`moneybin refresh --step {step}`" for step in retry_steps)
            + " or run `moneybin system doctor`.",
        ))
    elif partial:
        pairs.append((
            "Recovery",
            "Run `moneybin transform status` to inspect derived data.",
        ))
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title)]),
        policy=terminal,
        finite_read=False,
        receipt=True,
    )


def _stage_summary(stage: StageOutcome) -> str:
    """One line naming a stage and what it observably did.

    A stage that was reached and declined says so rather than reporting zeros:
    "nothing found" and "nothing examined" send the user to different remedies,
    and only the second is worth re-running.
    """
    label = _STAGE_LABELS.get(stage.step, stage.step)
    if stage.error is not None:
        return f"  {label}: failed"
    if not stage.ran:
        return f"  {label}: skipped (nothing examined)"
    counts = stage.counts
    if stage.step == "gsheet":
        detail = f"{counts['completed']:,} pulled, {counts['rows']:,} rows"
        if counts["non_complete"]:
            detail += f", {counts['non_complete']:,} incomplete"
        return f"  {label}: {detail}"
    if stage.step == "match":
        return (
            f"  {label}: {counts['auto_merged']:,} merged, "
            f"{counts['pending_review']:,} to review, "
            f"{counts['pending_transfers']:,} transfers to review"
        )
    if stage.step == "transform":
        return f"  {label}: rebuilt"
    if stage.step == "investment_match":
        return (
            f"  {label}: {stage.count('pending_unique'):,} unique, "
            f"{stage.count('pending_competing'):,} competing, "
            f"{stage.count('stale'):,} stale, {stage.count('suppressed'):,} suppressed"
        )
    if stage.step == "categorize":
        return (
            f"  {label}: {counts['total']:,} categorized "
            f"({counts['merchant']:,} merchant, {counts['rule']:,} rule, "
            f"{counts['plaid']:,} provider, "
            f"{counts['source_category_map']:,} source map)"
        )
    if stage.step == "identity":
        # Each domain reports only if it ran: one can fail while the other
        # succeeds, and a missing key means that domain never answered.
        parts: list[str] = []
        if "accounts_linked" in counts:
            parts.append(f"{counts['accounts_linked']:,} accounts linked")
        if "merchants_bound" in counts:
            parts.append(f"{counts['merchants_bound']:,} merchants bound")
        return f"  {label}: {', '.join(parts) if parts else 'no domains reported'}"
    if stage.step == "rates":
        return f"  {label}: {counts['rates_written']:,} written"
    return f"  {label}: ran"


class RefreshStepChoice(StrEnum):
    """User-selectable subset of ``orchestration.refresh.RefreshStep`` for Typer.

    Rejecting invalid step names at parse time surfaces a usage error
    (exit code 2) rather than a runtime UserError (exit code 1). The
    service-layer ``UNKNOWN_REFRESH_STEP`` check remains as
    defense-in-depth for programmatic callers.

    ``gsheet`` is intentionally omitted: the full ``refresh`` cascade
    auto-pulls connected sheets, and the user-facing CLI path to pull one
    on demand is the dedicated ``moneybin gsheet pull`` command — so a
    ``--step gsheet`` flag would be redundant. The capability stays
    reachable on the CLI (functional parity); only the spelling differs
    from MCP's ``refresh_run(steps=["gsheet"])``.
    """

    MATCH = "match"
    INVESTMENT_MATCH = "investment_match"
    TRANSFORM = "transform"
    CATEGORIZE = "categorize"
    IDENTITY = "identity"
    RATES = "rates"


def refresh_command(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    step: list[RefreshStepChoice] = typer.Option(
        None,
        "--step",
        help=(
            "Limit the cascade to one or more steps "
            "(repeatable; choose from match, investment_match, transform, categorize, identity, "
            "rates). Default: full cascade. Steps always run in canonical order "
            "(match → investment_match → transform → categorize → identity → rates) regardless of "
            "flag order."
        ),
    ),
) -> None:
    """Run refresh: matching, apply, categorization, identity, exchange rates.

    Single user-facing entry point for refreshing derived state from raw
    inputs. Idempotent. Matching, categorization and rates are best-effort: a
    real crash in any of them is surfaced (a ⚠️ warning here, that step's own
    `error` inside `stages` plus `recovery_actions` under `--output json`). An
    incomplete requested stage exits non-zero after its partial receipt. Identity failures expose
    only their domain in `identity_errors`. The rates step gathers the exchange
    rates this profile's own transactions, balances and holdings imply, so
    reports can convert without reaching the network; a pair the provider could
    not answer is reported and retried next run. A requested incomplete stage
    exits non-zero after its partial receipt.
    """
    from moneybin.adapters.refresh_adapters import (
        refresh_envelope,
        refresh_step_actions,
    )
    from moneybin.cli.output import render_or_json
    from moneybin.database import get_database
    from moneybin.orchestration.refresh import (
        expand_steps,
        refresh,
        step_outcome,
    )

    # StrEnum members compare equal to their string values, so downstream
    # service code that accepts ``list[str]`` works unchanged.
    steps: list[str] | None = [s.value for s in step] if step else None

    terminal = get_terminal_policy()
    try:
        with (
            handle_cli_errors(cli_actor="refresh_command"),
            get_database(read_only=False, operation_type="transform_apply") as db,
        ):
            with operation_progress(terminal, quiet=quiet) as report:
                result = refresh(db, steps=steps, progress=report)
    except KeyboardInterrupt:
        if output == OutputFormat.JSON:
            emit_json_failure(
                UserError(
                    "Refresh cancelled; saved scope is unknown",
                    code=error_codes.REFRESH_MODEL_FAILED,
                    hint="Run 'moneybin transform status' to inspect derived data.",
                    details={"saved_scope": "unknown", "outcome": "cancelled"},
                ),
                cli_actor="refresh_command",
            )
        else:
            emit_human_result(
                compose_human_result([
                    build_summary(
                        [
                            ("Saved state", "Saved scope is unknown"),
                            ("Next step", "`moneybin transform status`"),
                        ],
                        title=f"{terminal.symbols.attention} Refresh cancelled",
                    )
                ]),
                policy=terminal,
                finite_read=False,
                receipt=True,
            )
        raise typer.Exit(130) from None
    requested = expand_steps(steps)
    # Best-effort step crashes (matcher/categorizer) are warnings
    # (diagnostics → stderr), not informational output.
    # Emit them regardless of output format and regardless of --quiet (per
    # cli.md, -q suppresses status/✅, not warnings; JSON data still goes
    # cleanly to stdout) so a partial-pipeline failure is never silent. In
    # JSON mode the crash is also in the payload (that step's `stages` entry
    # plus recovery_actions); the stderr warning is the human/operator signal.
    steps_outcome = step_outcome(result, requested=requested)
    # Sits with the crash warnings, not with the ✅ status line, for the same
    # reason: this is a decision the *user* made being undone, so it survives
    # --quiet and is emitted under --output json too (where the count is also in
    # the payload). Every refresh reaches the reconciliation through the match
    # step, so an ordinary `moneybin refresh` after an import can hit it.
    warn_transfers_retired(result.transfers_retired, cause=RETIRED_SIDES_COLLAPSED)
    warn_refresh_steps(steps_outcome)
    # Retrying is the right advice for everything here except an unsupported
    # pair, which no number of refreshes will fill — so it suppresses the ✅
    # without earning the "re-run the failed step" hint below, whose own remedy
    # already rode the warning above.
    retry_steps = [
        step
        for action in refresh_step_actions(
            steps_outcome, apply_failed=result.error is not None
        )
        if action.tool == "refresh_run"
        for step in action.arguments["steps"]
    ]
    # The rates step is best-effort like the three above, so an unfilled pair
    # suppresses the ✅ for the same reason they do: a success banner printed
    # directly beneath the warning above contradicts it. A discarded rate joins
    # them without joining `retryable_error`: the provider answered, so the same
    # request returns the same unusable value however many times it is re-sent.
    has_step_error = steps_outcome.has_failure

    if output == OutputFormat.JSON:
        render_or_json(
            refresh_envelope(result, requested=requested),
            output,
            cli_actor="refresh_command",
        )
        if result.error is not None or has_step_error:
            raise typer.Exit(1)
        return

    # Suppress the step-retry hint when apply also failed: the apply error is
    # the blocker (reported by ❌ below), so "re-run the failed step" would
    # misdirect the agent before it resolves the blocking failure.
    _render_refresh_receipt(
        result,
        partial=has_step_error,
        retry_steps=retry_steps,
        transform_blocked=steps_outcome.transform_blocked,
    )
    if result.error is not None or has_step_error:
        raise typer.Exit(1)
