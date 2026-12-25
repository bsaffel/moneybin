"""A statement MoneyBin cannot read never becomes a table, on any surface.

smart-import-recovery.md Requirement 2: on the CLI, MCP and the inbox alike, an
unreadable statement leaves no ``raw.pdf_seeds`` row and exactly one ``failed``
import-log row. A document that is not a statement still imports as a table.
"""

from __future__ import annotations

import dataclasses
import json
import shutil
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, get_args

import pytest
import yaml
from pytest import MonkeyPatch
from typer.testing import CliRunner

import moneybin.extractors.pdf.routing as routing
from moneybin import error_codes
from moneybin.cli.commands.import_cmd import app
from moneybin.database import Database, get_database
from moneybin.errors import UserError
from moneybin.extractors.pdf.ir import PdfDocument
from moneybin.mcp.tools.import_tools import import_files_coarse
from moneybin.metrics.registry import PDF_IMPORT_TOTAL
from moneybin.services.import_confirmation import (
    AIAssistanceRequired,
    ImportConfirmationRequiredError,
)
from moneybin.services.import_service import (
    _BRIDGE_ELIGIBLE_REASONS,  # pyright: ignore[reportPrivateUsage]  # the set under test
    ImportService,
    PDFNeedsExtractionError,
    PDFNoTablesError,
)
from moneybin.services.inbox_service import InboxService
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings, use_mcp_host
from tests.moneybin.pdf_statement_fixtures import (
    write_card_disclosure_table_pdf,
    write_card_text_only_pdf,
    write_debit_credit_statement_pdf,
    write_european_statement_pdf,
    write_header_without_rows_pdf,
    write_holdings_pdf,
    write_plain_text_pdf,
)

pytestmark = pytest.mark.integration

Surface = Callable[[Path], Awaitable[dict[str, Any]]]

_REASONS = sorted(
    set(get_args(routing._Reason)) - {"passed"}  # pyright: ignore[reportPrivateUsage]  # every reason routing can emit
)
_UNREADABLE_DOCUMENTS = [
    write_card_disclosure_table_pdf,
    write_header_without_rows_pdf,
    write_card_text_only_pdf,
    write_european_statement_pdf,
]


def _import_log() -> list[tuple[Any, ...]]:
    with get_database(read_only=True) as db:
        return db.execute(
            "SELECT status, rows_total, rows_imported, outcome FROM app.import_log"
        ).fetchall()


def _seed_count() -> int:
    with get_database(read_only=True) as db:
        row = db.execute("SELECT COUNT(*) FROM raw.pdf_seeds").fetchone()
    assert row is not None
    return row[0]


@pytest.fixture(params=["cli", "mcp", "inbox"])
def surface(
    request: pytest.FixtureRequest,
    consent_db: Path,
    tmp_path: Path,
    monkeypatch: MonkeyPatch,
) -> Surface:
    """Import one PDF through the named surface; return its per-file result."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)

    async def _cli(path: Path) -> dict[str, Any]:
        result = CliRunner().invoke(
            app, ["files", str(path), "--no-refresh", "-o", "json"]
        )
        [row] = json.loads(result.stdout)["data"]["files"]
        assert (result.exit_code == 0) == (row["status"] == "imported")
        return {"ok": row["status"] == "imported", **row}

    async def _mcp(path: Path) -> dict[str, Any]:
        env = await import_files_coarse(paths=[str(path)], refresh=False)
        body = json.loads(env.to_json())
        files = body["data"].get("files")
        if not files:  # the consent request replaces the per-file rows
            assert body["data"]["status"] == "ai_assistance_required"
            return {"ok": False, "offers_ai_help": True}
        return {"ok": files[0]["status"] == "imported", **files[0]}

    async def _inbox(path: Path) -> dict[str, Any]:
        with get_database(read_only=False) as db:
            svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
            svc.ensure_layout()
            shutil.copy(path, svc.inbox_dir)
            result = svc.sync(year_month="2026-05", refresh=False)
        [entry] = [*result.processed, *result.failed]
        return {"ok": bool(result.processed), **entry}

    return {"cli": _cli, "mcp": _mcp, "inbox": _inbox}[request.param]


def _force_decision(
    monkeypatch: MonkeyPatch, *, reason: str, card_markers: tuple[str, ...] = ()
) -> None:
    """Make routing report ``reason`` for whatever document it reads."""
    real_route = routing.route_pdf_import

    def _route(doc: PdfDocument, db: Database) -> routing.RouteDecision:
        return dataclasses.replace(
            real_route(doc, db),
            reason=reason,  # type: ignore[arg-type]  # parametrized literal
            card_markers=card_markers,
        )

    monkeypatch.setattr(routing, "route_pdf_import", _route)


@pytest.mark.parametrize("reason", _REASONS)
async def test_every_unreadable_reason_fails_without_seeding(
    surface: Surface, tmp_path: Path, monkeypatch: MonkeyPatch, reason: str
) -> None:
    # A table that would seed if the reason were ignored.
    source = write_holdings_pdf(tmp_path)
    markers = ("minimum payment",) if reason == "no_transaction_table" else ()
    _force_decision(monkeypatch, reason=reason, card_markers=markers)

    row = await surface(source)

    assert row["ok"] is False
    assert _seed_count() == 0
    assert _import_log() == [("failed", 0, 0, "needs_help")]


@pytest.mark.parametrize("write_pdf", _UNREADABLE_DOCUMENTS)
async def test_real_unreadable_documents_fail_without_seeding(
    surface: Surface, tmp_path: Path, write_pdf: Callable[[Path], Path]
) -> None:
    row = await surface(write_pdf(tmp_path))

    assert row["ok"] is False
    assert row["error_code"] in {
        error_codes.IMPORT_PDF_NEEDS_HELP,
        "needs_extraction",  # the inbox's own vocabulary
    }
    assert _seed_count() == 0
    assert _import_log() == [("failed", 0, 0, "needs_help")]


async def test_a_document_that_is_not_a_statement_still_seeds(
    surface: Surface, tmp_path: Path
) -> None:
    row = await surface(write_holdings_pdf(tmp_path))

    assert row["ok"] is True
    assert _seed_count() == 2
    assert _import_log() == [("complete", 2, 2, "kept_as_tables")]


async def test_text_without_tables_is_unsupported_not_a_statement(
    surface: Surface, tmp_path: Path
) -> None:
    row = await surface(write_plain_text_pdf(tmp_path))

    assert row["ok"] is False
    assert row["error_code"] == error_codes.IMPORT_PDF_NO_TABLES
    assert row.get("hint") or row.get("suggestion")
    assert _import_log() == [("failed", 0, 0, "unsupported")]


def test_cli_text_output_reports_an_unreadable_statement(
    consent_db: Path, tmp_path: Path
) -> None:
    source = write_debit_credit_statement_pdf(tmp_path)
    twin = shutil.copy(source, tmp_path / "twin.pdf")

    single = CliRunner().invoke(app, ["files", str(source), "--no-refresh"])
    batch = CliRunner().invoke(app, ["files", str(source), str(twin), "--no-refresh"])

    for result in (single, batch):
        assert result.exit_code == 1
        assert "Traceback" not in result.output
        assert "moneybin import preview" in result.output
    assert _seed_count() == 0
    assert _import_log() == [("failed", 0, 0, "needs_help")] * 3


@pytest.mark.parametrize("output", ["text", "json"])
def test_cli_preview_reports_an_unreadable_statement_cleanly(
    consent_db: Path, tmp_path: Path, output: str
) -> None:
    source = write_european_statement_pdf(tmp_path)

    result = CliRunner().invoke(app, ["preview", str(source), "-o", output])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    if output == "json":
        error = json.loads(result.stdout)["error"]
        assert error["code"] == error_codes.IMPORT_PDF_NEEDS_HELP
        assert error["hint"]
    assert _import_log() == []


@pytest.mark.parametrize("reason", _REASONS)
def test_error_offers_ai_help_only_where_it_can_help(
    db: Database, tmp_path: Path, monkeypatch: MonkeyPatch, reason: str
) -> None:
    _force_decision(monkeypatch, reason=reason, card_markers=("minimum payment",))
    counter = PDF_IMPORT_TOTAL.labels(outcome="needs_extraction", rung="deterministic")
    before = counter._value.get()  # type: ignore[reportPrivateUsage]  # prometheus internals

    with pytest.raises(PDFNeedsExtractionError) as excinfo:
        ImportService(db).import_file(write_holdings_pdf(tmp_path), refresh=False)

    error = excinfo.value
    assert isinstance(error, UserError)
    assert error.code == error_codes.IMPORT_PDF_NEEDS_HELP
    assert error.reason == reason
    assert error.hint is not None
    assert ("moneybin import preview" in error.hint) == (
        reason in _BRIDGE_ELIGIBLE_REASONS
    )
    assert counter._value.get() == before + 1  # type: ignore[reportPrivateUsage]  # prometheus internals


def test_a_future_routing_reason_fails_closed(
    db: Database, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    _force_decision(monkeypatch, reason="some_future_reason")

    with pytest.raises(PDFNeedsExtractionError):
        ImportService(db).import_file(write_holdings_pdf(tmp_path), refresh=False)


@pytest.mark.parametrize("write_pdf", _UNREADABLE_DOCUMENTS)
def test_preview_refuses_what_import_refuses_and_logs_nothing(
    db: Database, tmp_path: Path, write_pdf: Callable[[Path], Path]
) -> None:
    with pytest.raises(PDFNeedsExtractionError):
        ImportService(db).pdf_preview(write_pdf(tmp_path))

    assert db.execute("SELECT COUNT(*) FROM app.import_log").fetchone() == (0,)


def test_preview_refuses_a_text_pdf_with_no_tables_as_import_does(
    db: Database, tmp_path: Path
) -> None:
    with pytest.raises(PDFNoTablesError) as excinfo:
        ImportService(db).pdf_preview(write_plain_text_pdf(tmp_path))

    assert excinfo.value.code == error_codes.IMPORT_PDF_NO_TABLES
    assert db.execute("SELECT COUNT(*) FROM app.import_log").fetchone() == (0,)


async def test_ai_help_request_never_offers_a_seed_fallback(
    consent_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)

    env = await import_files_coarse(
        paths=[str(write_debit_credit_statement_pdf(tmp_path))], refresh=False
    )
    body = json.loads(env.to_json())

    assert "consent_request" in body["data"]
    actions = " ".join(body["actions"])
    assert "seed" not in actions
    assert "moneybin import files" not in actions


def test_preview_still_describes_a_document_that_is_not_a_statement(
    db: Database, tmp_path: Path
) -> None:
    preview = ImportService(db).pdf_preview(write_holdings_pdf(tmp_path))

    assert preview.deterministic is False
    assert preview.decision_reason == "no_transaction_table"


def test_agent_import_offers_ai_help_and_leaves_one_failed_row(
    db: Database, tmp_path: Path
) -> None:
    with pytest.raises(ImportConfirmationRequiredError) as excinfo:
        ImportService(db).import_file(
            write_debit_credit_statement_pdf(tmp_path),
            refresh=False,
            actor_kind="agent",
        )

    assert isinstance(excinfo.value.outcome.proposed, AIAssistanceRequired)
    assert db.execute(
        "SELECT status, rows_total, rows_imported FROM app.import_log"
    ).fetchall() == [("failed", 0, 0)]


@pytest.mark.parametrize(
    ("write_pdf", "offers_ai_help"),
    [(write_debit_credit_statement_pdf, True), (write_european_statement_pdf, False)],
)
def test_inbox_suggestion_matches_what_can_help(
    db: Database,
    tmp_path: Path,
    write_pdf: Callable[[Path], Path],
    offers_ai_help: bool,
) -> None:
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    shutil.copy(write_pdf(tmp_path), svc.inbox_dir)

    [entry] = svc.sync(year_month="2026-05", refresh=False).failed

    sidecar = yaml.safe_load((svc.root / str(entry["sidecar"])).read_text())
    for report in (entry, sidecar):
        suggestion = str(report["suggestion"])
        assert report["error_code"] == "needs_extraction"
        assert ("moneybin import preview" in suggestion) == offers_ai_help
        assert "moneybin import files" not in suggestion
