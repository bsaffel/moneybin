"""`moneybin privacy log` — recent consent + privacy log events."""

from __future__ import annotations

import typer

from moneybin.cli.filters import limit_option
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import get_terminal_policy, handle_cli_errors
from moneybin.config import get_current_profile
from moneybin.privacy.log import MAX_LOG_ROWS, read_privacy_events_page
from moneybin.privacy.payloads.consent import PrivacyLogPayload, PrivacyLogRow
from moneybin.protocol.envelope import build_envelope


def privacy_log(
    limit: int = limit_option(50, detail=f" (at most {MAX_LOG_ROWS:,})"),
    actor: str | None = typer.Option(None, "--actor", help="Filter by actor"),
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """Show recent privacy log events (consent grants/revokes + tool calls)."""
    filters: dict[str, object] = {}
    if actor is not None:
        filters["actor"] = actor
    with handle_cli_errors():
        # Finding the log does not check the profile, so a missing one would
        # read as an empty log.
        get_current_profile()
        page = read_privacy_events_page(filters, limit=min(limit, MAX_LOG_ROWS))
    payload = PrivacyLogPayload(
        events=[PrivacyLogRow.from_event(e) for e in page.events]
    )
    render_or_json(
        build_envelope(
            data=payload,
            total_count=page.total_count,
            returned_count=len(payload.events),
        ),
        output,
        cli_actor="privacy_log",
    )
    if output == OutputFormat.JSON:
        return
    scope = f"actor={actor}" if actor is not None else "all actors"
    heading = (
        f"Showing last {len(payload.events):,} of {page.total_count:,} events ({scope})"
    )
    if not payload.events:
        emit_human_result(
            compose_human_result([
                build_summary(
                    [("Privacy log", f"No events matched {scope}.")], title=heading
                )
            ]),
            policy=get_terminal_policy(no_pager=no_pager),
            finite_read=True,
            no_pager=no_pager,
        )
        return
    # One labelled block per event, not a table row: a timestamp, an action and
    # an actor fill 80 columns between them, which left the class list a
    # five-character column to fold into.
    parts: list[object] = [heading]
    for event in payload.events:
        parts.extend(("", build_summary(_event_facts(event), title=event.ts)))
    emit_human_result(
        compose_human_result(parts),
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
    )


def _event_facts(event: PrivacyLogRow) -> list[tuple[str, str | int]]:
    """One event's labelled facts, from its own kind of record."""
    facts: list[tuple[str, str | int]] = [
        ("Action", event.action),
        ("Actor", event.actor),
    ]
    if event.action == "tool_call":
        facts.extend((
            ("Sensitivity", event.sensitivity or "(n/a)"),
            ("Classes", ", ".join(event.classes_returned or []) or "(none)"),
            ("Rows", event.row_count if event.row_count is not None else "(n/a)"),
        ))
        if event.sharing_decision is not None:
            facts.append(("Consent", event.sharing_decision))
        return facts
    facts.extend((
        ("Category", event.feature_category or "-"),
        ("Backend", event.backend or "-"),
    ))
    if event.consent_mode:
        facts.append(("Mode", event.consent_mode))
    return facts
