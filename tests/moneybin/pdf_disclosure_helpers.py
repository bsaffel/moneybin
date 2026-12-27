"""Shared stubs for PDF disclosure-consent tests (MCP host context, inbox settings)."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from pytest import MonkeyPatch

import moneybin.mcp.pdf_disclosure as disclosure_module
from moneybin.config import ImportSettings, MoneyBinSettings
from moneybin.database import Database
from moneybin.services.inbox_service import InboxService
from tests.moneybin.pdf_statement_fixtures import write_credits_first_card_statement_pdf


def mcp_host_ctx(
    *,
    name: str | None = "claude-ai",
    elicit: AsyncMock | None = None,
    transport: str = "stdio",
    session_id: str = "session-a",
    protocol_version: str = "2025-06-18",
) -> MagicMock:
    """A stand-in FastMCP context reporting the given ``clientInfo`` name."""
    ctx = MagicMock()
    ctx.session_id = session_id
    ctx.request_context.protocol_version = protocol_version
    ctx.session.client_params.client_info.name = name
    ctx.session.client_params.client_info.version = "1.0.0"
    ctx.transport = transport
    ctx.elicit = elicit or AsyncMock()
    return ctx


def use_mcp_host(
    monkeypatch: MonkeyPatch, ctx: MagicMock | None, *, elicits: bool = False
) -> None:
    """Make the disclosure module see ``ctx`` as the active MCP context."""

    def _supports(_ctx: object) -> bool:
        return elicits

    monkeypatch.setattr(disclosure_module, "_active_context", lambda: ctx)
    monkeypatch.setattr(disclosure_module, "supports_elicitation", _supports)


def make_inbox_settings(tmp_path: Path) -> MoneyBinSettings:
    return MoneyBinSettings(
        profile="test",
        import_=ImportSettings(inbox_root=tmp_path / "MoneyBin"),
    )


def drain_cards_into_pending(
    db: Database, tmp_path: Path, cards: Mapping[str, tuple[str | None, str]]
) -> InboxService:
    """Drain one statement per ``name: (account number, period)`` into pending/.

    The period is ``MM`` or ``MM/YYYY``.
    """
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    for name, (account_number, period) in cards.items():
        month, _, year = period.partition("/")
        write_credits_first_card_statement_pdf(
            svc.inbox_dir,
            name=name,
            account_number=account_number,
            month=month,
            year=year or "2024",
        )
    drained = svc.sync(year_month="2026-05", refresh=False)
    assert {e["reason"] for e in drained.pending} == {"sign_convention"}
    assert len(drained.pending) == len(cards)
    return svc
