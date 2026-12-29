"""Shared stubs for PDF disclosure-consent tests (MCP host context, inbox settings)."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

from pytest import MonkeyPatch

import moneybin.extractors.pdf.fingerprint as fingerprint_module
import moneybin.mcp.pdf_disclosure as disclosure_module
from moneybin.config import ImportSettings, MoneyBinSettings
from moneybin.database import Database
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from moneybin.services.inbox_service import InboxService
from moneybin.tables import ACCOUNT_LINKS, TABULAR_TRANSACTIONS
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
    db: Database,
    tmp_path: Path,
    cards: Mapping[str, tuple[str | None, str]],
    *,
    institutions: Mapping[str, str] | None = None,
    extra_lines: Mapping[str, str] | None = None,
) -> InboxService:
    """Drain one statement per ``name: (account number, period)`` into pending/.

    The period is ``MM`` or ``MM/YYYY``. ``institutions`` and ``extra_lines``
    change what the named statements print.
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
            institution=(institutions or {}).get(
                name, "Fernhollow Example Cooperative"
            ),
            extra_line=(extra_lines or {}).get(name),
        )
    drained = svc.sync(year_month="2026-05", refresh=False)
    assert {e["reason"] for e in drained.pending} == {"sign_convention"}
    assert len(drained.pending) == len(cards)
    return svc


def ask_for_account_instead(pending_file: Path) -> None:
    """Make a waiting file's sidecar ask which account its card belongs to."""
    sidecar = pending_file.with_name(pending_file.name + ".pending.yml")
    asked = sidecar.read_text()
    changed = asked.replace("reason: sign_convention", "reason: account_confirmation")
    assert changed != asked
    sidecar.write_text(changed)


def leave_a_asking_its_account(
    db: Database, folder: Path, *, c_asks: str, c_last_four: str = "1234"
) -> Path:
    """Make ``a.pdf`` stop on its account, with only ``c.pdf`` still waiting.

    Loading ``b``, which prints ``a``'s card, saves the layout and gives ``a``
    an account to choose. ``c`` asks its ``sign`` or ``account`` question.
    """
    loaded = folder / "b.pdf"
    ImportService(db).import_file(loaded, ImportRequest(confirm=True), refresh=False)
    loaded.with_name("b.pdf.pending.yml").unlink()
    loaded.unlink()
    sidecar = folder / "c.pdf.pending.yml"
    sidecar.write_text(sidecar.read_text().replace("5678", c_last_four))
    if c_asks == "account":
        ask_for_account_instead(folder / "c.pdf")
    return folder / "a.pdf"


def name_card_institution(monkeypatch: MonkeyPatch) -> None:
    """Let MoneyBin name the institution the synthetic card statement prints."""
    monkeypatch.setattr(fingerprint_module, "_KNOWN_ISSUERS", ["Fernhollow"])


def statement_account(db: Database, filename: str) -> str:
    """The one account a loaded statement's rows belong to."""
    rows = db.execute(
        f"""
        SELECT DISTINCT link.account_id
        FROM {TABULAR_TRANSACTIONS.full_name} AS txn
        JOIN {ACCOUNT_LINKS.full_name} AS link
          ON link.status = 'accepted'
         AND link.source_type = txn.source_type
         AND link.source_origin = txn.source_origin
         AND link.ref_value = txn.source_account_key
        WHERE ENDS_WITH(txn.source_file, ?)
        """,  # noqa: S608  # TableRef constants
        [f"/{filename}"],
    ).fetchall()
    assert len(rows) == 1
    return str(rows[0][0])
