"""Typed cells for the Python models' ``fetchdf`` frames.

``fetchdf`` returns DECIMAL as float64, so the loaders CAST every decimal, date
and timestamp to VARCHAR in SQL and parse it back here, exactly.
"""

from __future__ import annotations

import typing as t
from datetime import date, datetime
from decimal import Decimal

import pandas as pd

from moneybin.temporal import parse_utc


def row_dicts(frame: pd.DataFrame) -> list[dict[str, object]]:
    """DataFrame -> row dicts with typed cells.

    ``fetchdf`` yields a DataFrame whose cell types pyright cannot infer; this
    single cast localizes the Unknown so every downstream cell access is typed
    ``object`` and flows cleanly into the ``opt_*`` helpers.
    """
    return t.cast(
        "list[dict[str, object]]",
        frame.to_dict(orient="records"),  # pyright: ignore[reportUnknownMemberType]
    )


def opt_str(value: object) -> str | None:
    """A VARCHAR-cast cell -> ``str`` or ``None``.

    Guards float ``NaN`` (which can surface when an all-NULL column comes back as
    float64 rather than object dtype) via the not-equal-to-itself test — a
    pandas-stub-free check that never trips on a real string.
    """
    if value is None:
        return None
    if isinstance(value, float) and value != value:
        return None
    return str(value)


def opt_decimal(value: object) -> Decimal | None:
    """Exact Decimal from a VARCHAR-cast cell; ``None`` passes through."""
    text = opt_str(value)
    return Decimal(text) if text is not None else None


def opt_date(value: object) -> date | None:
    """Python ``date`` from a VARCHAR-cast DATE cell; ``None`` passes through."""
    text = opt_str(value)
    return date.fromisoformat(text) if text is not None else None


def opt_timestamp(value: object) -> datetime | None:
    """UTC ``datetime`` from a VARCHAR-cast TIMESTAMPTZ cell; ``None`` passes.

    Raises on a value with no offset, which would name no particular instant.
    """
    text = opt_str(value)
    return parse_utc(text) if text is not None else None
