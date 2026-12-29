"""Typed payloads for the profile metadata MCP + CLI surfaces.

All fields are LOW-tier: a profile name and a home currency are operational
metadata, not financial data. No balance, amount, or account identifier
appears here.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Annotated, Literal

from moneybin.privacy.taxonomy import DataClass


@dataclass(frozen=True, slots=True)
class ProfilePayload:
    """Result of the ``profile`` read.

    ``home_currency`` is ``None`` when the user has not chosen one. That is a
    real answer — consumers must not substitute ``'USD'``, which would
    mislabel a foreign-currency profile's money.

    Carries no ``database_exists`` flag: the tool reads the database to answer
    at all, so a missing one surfaces as a classified error envelope rather
    than a field. A field that can only ever be ``True`` invites an agent to
    branch on it and never take the other branch. The CLI's ``profile show``
    reports it because it can inspect a profile it has not opened.
    """

    name: Annotated[str, DataClass.RECORD_ID]
    reporting_timezone: Annotated[str, DataClass.RECORD_ID]
    home_currency: Annotated[str | None, DataClass.CURRENCY]
    display_currency_targets: Annotated[tuple[str, ...], DataClass.CURRENCY]


@dataclass(frozen=True, slots=True)
class ProfileSetPayload:
    """Effective profile settings after one ``profile_set`` mutation."""

    reporting_timezone: Annotated[str, DataClass.RECORD_ID]
    home_currency: Annotated[str | None, DataClass.CURRENCY]
    display_currency_targets: Annotated[tuple[str, ...], DataClass.CURRENCY]
    # The tool's description promises reversal via system_audit_undo; without
    # the id here the caller would have to search audit history and guess which
    # operation was theirs.
    operation_id: Annotated[str, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ProfileConfigSetPayload:
    """One ``config.yaml`` value saved by ``moneybin profile set``.

    Names the key only: the value may be a credential.
    """

    name: Annotated[str, DataClass.RECORD_ID]
    key: Annotated[str, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ProfileCreatePayload:
    """Result of ``moneybin profile create``."""

    name: Annotated[str, DataClass.RECORD_ID]
    path: Annotated[str, DataClass.RECORD_ID]
    previous_profile: Annotated[str | None, DataClass.RECORD_ID]
    """The active profile before this one replaced it."""
    reporting_timezone: Annotated[str, DataClass.RECORD_ID]
    home_currency: Annotated[str | None, DataClass.CURRENCY]
    completed_existing: Annotated[bool, DataClass.TXN_TYPE]
    """Whether an unfinished profile was completed instead of a new one made."""
    database_preserved: Annotated[bool, DataClass.TXN_TYPE]
    inbox_path: Annotated[str | None, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ProfileSwitchPayload:
    """Result of ``moneybin profile switch``."""

    name: Annotated[str, DataClass.RECORD_ID]
    previous_profile: Annotated[str | None, DataClass.RECORD_ID]


@dataclass(frozen=True, slots=True)
class ProfileDeletePayload:
    """Result of ``moneybin profile delete``."""

    name: Annotated[str, DataClass.RECORD_ID]
    status: Annotated[Literal["deleted"], DataClass.TXN_TYPE]
