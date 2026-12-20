"""Confidence scorer for PDF extraction recipes (Req 2: threshold-based auto-derive).

A weighted blend of required-field completeness (0.7) and important-field
completeness (0.3). Scores >= _THRESHOLD are considered high-confidence and
eligible for automatic recipe derivation (Task 7); lower scores fall back to
seed routing (Phase 1 path).
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any

_REQUIRED_WEIGHT = 0.7
_IMPORTANT_WEIGHT = 0.3
_THRESHOLD = 0.7  # Req 2; spec default — module constant for Phase 2a

# How many rows the sign proposal shows as before/after samples.
_SIGN_SAMPLE_LIMIT = 3
_PAYMENT_DESCRIPTION = re.compile(r"\b(payment|pymt|autopay)\b", re.IGNORECASE)


def score(
    *,
    required_filled: int,
    required_total: int,
    important_filled: int,
    important_total: int,
) -> float:
    """Return a confidence score in [0.0, 1.0] for an extraction result.

    When a total is zero the corresponding ratio defaults to 1.0 (vacuously
    satisfied — no fields of that class were declared).
    """
    req = required_filled / required_total if required_total else 1.0
    imp = important_filled / important_total if important_total else 1.0
    return _REQUIRED_WEIGHT * req + _IMPORTANT_WEIGHT * imp


def is_high_confidence(s: float) -> bool:
    """Return True if *s* meets or exceeds the auto-derive threshold."""
    return s >= _THRESHOLD


def sign_sample_rows(
    rows: list[dict[str, Any]], *, limit: int = _SIGN_SAMPLE_LIMIT
) -> list[dict[str, str]]:
    """Show the flip concretely: what the statement printed vs what we'd record.

    Samples a payment row if one is recognized and both printed polarities when
    both exist, so a statement that lists all its credits first cannot make a
    correct proposal look wrong. Rows keep statement order.
    """
    priced = [row for row in rows if row.get("amount") is not None]
    amounts = [Decimal(str(row["amount"])) for row in priced]

    # A payment prints as a credit on a card, so a positive "late payment fee"
    # must not be taken for one while a negative payment row exists.
    payments = sorted(
        (
            index
            for index, row in enumerate(priced)
            if _PAYMENT_DESCRIPTION.search(str(row.get("description", "")))
        ),
        key=lambda index: amounts[index] >= 0,
    )
    chosen = payments[:1]
    if not any(amounts[index] > 0 for index in chosen):
        chosen += [index for index, amount in enumerate(amounts) if amount > 0][:1]
    if not any(amounts[index] < 0 for index in chosen):
        chosen += [index for index, amount in enumerate(amounts) if amount < 0][:1]
    chosen += [index for index in range(len(priced)) if index not in chosen]

    return [
        {
            "description": str(priced[index].get("description", ""))[:60],
            "as_printed": str(priced[index]["amount"]),
            "as_recorded": str(-amounts[index]),
        }
        for index in sorted(chosen[:limit])
    ]


def sign_row_counts(
    rows: list[dict[str, Any]],
) -> tuple[int, int] | tuple[None, None]:
    """Count the rows printed positive and negative; a zero amount is neither.

    Unknown, not zero, when no row carries an `amount` (split debit/credit).
    """
    amounts = [
        Decimal(str(row["amount"])) for row in rows if row.get("amount") is not None
    ]
    if not amounts:
        return (None, None)
    return (
        sum(amount > 0 for amount in amounts),
        sum(amount < 0 for amount in amounts),
    )
