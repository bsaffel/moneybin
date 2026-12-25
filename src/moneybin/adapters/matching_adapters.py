"""Adapters that turn `app.match_decisions` read rows into typed payload rows.

`get_pending` and `get_log` hand back untyped dicts, and four call sites — two
MCP tools, the normalized reviews queue, and the CLI — each need the same
projection of them. Written once here so a column added to the decision table
reaches every surface, and so the NULL `confidence_score` an exact-id match
records cannot survive on one surface and be flattened on the next.

Pure: no I/O, no side-effects. The envelope's `actions` are the caller's,
because the two surfaces speak disjoint vocabularies — MCP names tools, the CLI
names commands — and a shared hint is wrong for one of them whichever it names.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any, cast

from moneybin.privacy.payloads.transactions import (
    MatchesHistoryPayload,
    MatchesPendingPayload,
    MatchHistoryRow,
    MatchPendingRow,
    MatchSide,
)
from moneybin.protocol.envelope import (
    ResponseEnvelope,
    build_envelope,
    resolve_display_currency,
)
from moneybin.temporal import format_utc


def _score(row: dict[str, Any]) -> float | None:
    """This decision's confidence, keeping "no score recorded" distinct from zero.

    An exact-id match records no score at all. Coercing that to 0.0 reports it
    as a zero-confidence result — evidence against the match rather than the
    absence of evidence — and diverges from the text surface, which prints a
    dash for the same row (`confidence_cell`).
    """
    value = row.get("confidence_score")
    return None if value is None else float(value)


def _side(transaction: dict[str, Any] | None) -> MatchSide | None:
    """Project one side's transaction; None says its source row is not loaded."""
    if transaction is None:
        return None
    return MatchSide(
        account_id=str(transaction["account_id"]),
        account_name=transaction["account_name"],
        transaction_date=str(transaction["transaction_date"]),
        amount=transaction["amount"],
        currency_code=transaction["currency_code"],
        description=transaction["description"],
    )


def match_pending_row(row: dict[str, Any]) -> MatchPendingRow:
    """Project one pending decision row."""
    return MatchPendingRow(
        match_id=str(row["match_id"]),
        match_type=str(row.get("match_type") or "dedup"),
        match_tier=cast("str | None", row.get("match_tier")),
        confidence_score=_score(row),
        source_type_a=str(row["source_type_a"]),
        source_transaction_id_a=str(row["source_transaction_id_a"]),
        source_type_b=str(row["source_type_b"]),
        source_transaction_id_b=str(row["source_transaction_id_b"]),
        match_status=str(row["match_status"]),
        component_key=str(row["component_key"]),
        transaction_a=_side(row["transaction_a"]),
        transaction_b=_side(row["transaction_b"]),
    )


def matches_display_currency(rows: Iterable[MatchPendingRow]) -> str | None:
    """The one currency every loaded side is in, else None."""
    return resolve_display_currency(
        side.currency_code
        for row in rows
        for side in (row.transaction_a, row.transaction_b)
        if side is not None
    )


def match_history_row(row: dict[str, Any]) -> MatchHistoryRow:
    """Project one terminal decision row."""
    decided_at = row.get("decided_at")
    return MatchHistoryRow(
        match_id=str(row["match_id"]),
        match_type=str(row.get("match_type") or "dedup"),
        match_status=str(row["match_status"]),
        match_tier=cast("str | None", row.get("match_tier")),
        confidence_score=_score(row),
        decided_by=str(row.get("decided_by") or "unknown"),
        decided_at=None if decided_at is None else format_utc(decided_at),
        source_type_a=str(row["source_type_a"]),
        source_type_b=str(row["source_type_b"]),
    )


def matches_pending_envelope(
    rows: list[dict[str, Any]],
    *,
    total_count: int,
    n_dedup_groups: int,
    actions: list[str],
) -> ResponseEnvelope[MatchesPendingPayload]:
    """Wrap one page of the pending queue.

    ``n_dedup_groups`` counts components across the FULL queue rather than this
    page, so a paginated reviewer still sees how many transactions really need
    review.
    """
    matches = [match_pending_row(row) for row in rows]
    return build_envelope(
        data=MatchesPendingPayload(n_dedup_groups=n_dedup_groups, matches=matches),
        display_currency=matches_display_currency(matches),
        total_count=total_count,
        returned_count=len(rows),
        actions=actions,
    )


def matches_history_envelope(
    rows: list[dict[str, Any]],
    *,
    actions: list[str],
) -> ResponseEnvelope[MatchesHistoryPayload]:
    """Wrap the recent-decisions log."""
    return build_envelope(
        data=MatchesHistoryPayload(matches=[match_history_row(row) for row in rows]),
        actions=actions,
    )
