"""Every inbox drain entry agrees with its folder and its app.import_log row."""

from __future__ import annotations

import re
import shutil
from pathlib import Path

import pytest
import yaml

from moneybin.database import Database
from moneybin.services.inbox_service import InboxService, InboxSyncResult
from moneybin.tables import IMPORT_LOG, OFX_BALANCES
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings
from tests.moneybin.pdf_statement_fixtures import (
    write_checking_statement_pdf,
    write_debit_credit_statement_pdf,
    write_holdings_pdf,
    write_plain_text_pdf,
    write_scanned_statement_pdf,
)

_SAMPLE_OFX = Path(__file__).parents[2] / "fixtures" / "sample_statement.qfx"

_FOLDERS = {
    "imported": "processed",
    "already_imported": "processed",
    "kept_as_tables": "processed",
    "needs_decision": "pending",
    "needs_help": "failed",
    "unsupported": "failed",
}


def _balances_only_ofx() -> str:
    """The sample statement with no transactions, on its own account."""
    text = _SAMPLE_OFX.read_text()
    text = re.sub(r"<STMTTRN>.*?</STMTTRN>\n", "", text, flags=re.DOTALL)
    return text.replace("9876543210", "1111222233")


def _fill_inbox(svc: InboxService, tmp_path: Path) -> None:
    """Drop one synthetic file per outcome, named after what it exercises."""
    build = tmp_path / "build"
    build.mkdir()
    for name, writer in (
        ("checking.pdf", write_checking_statement_pdf),
        ("holdings.pdf", write_holdings_pdf),
        ("debit-credit.pdf", write_debit_credit_statement_pdf),
        ("plain-text.pdf", write_plain_text_pdf),
        ("scanned.pdf", write_scanned_statement_pdf),
    ):
        out = build / name.removesuffix(".pdf")
        out.mkdir()
        shutil.copy(writer(out), svc.inbox_dir / name)
    shutil.copy(_SAMPLE_OFX, svc.inbox_dir / "statement-a.qfx")
    shutil.copy(_SAMPLE_OFX, svc.inbox_dir / "statement-b.qfx")
    (svc.inbox_dir / "balances-only.ofx").write_text(_balances_only_ofx())
    (svc.inbox_dir / "corrupt.ofx").write_text("OFXHEADER:100\nnot an ofx body\n")
    (svc.inbox_dir / "header-only.csv").write_text("Date,Amount,Description\n")
    (svc.inbox_dir / "mystery.csv").write_text("foo,bar,baz\n1,2,3\n")
    (svc.inbox_dir / "notes.xyz").write_text("just notes\n")


def _log_rows(db: Database, source: Path) -> list[tuple[str, int]]:
    return db.execute(
        f"SELECT outcome, rows_imported FROM {IMPORT_LOG.full_name} "  # noqa: S608  # TableRef constant
        "WHERE source_file IN (?, ?)",
        [str(source), str(source.resolve())],
    ).fetchall()


def _by_name(result: InboxSyncResult) -> dict[str, tuple[str, dict[str, object]]]:
    return {
        str(entry["filename"]): (bucket, entry)
        for bucket, entries in (
            ("processed", result.processed),
            ("failed", result.failed),
            ("pending", result.pending),
        )
        for entry in entries
    }


@pytest.mark.integration
def test_mixed_drain_entries_match_folder_and_import_log(
    db: Database, tmp_path: Path
) -> None:
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    _fill_inbox(svc, tmp_path)
    names = sorted(p.name for p in svc.inbox_dir.iterdir())

    result = svc.sync(year_month="2026-05", refresh=False)
    entries = _by_name(result)

    assert sorted(entries) == names
    for name, (bucket, entry) in entries.items():
        outcome = str(entry["outcome"])
        assert bucket == _FOLDERS[outcome], (name, entry)
        assert (svc.root / str(entry["moved_to"])).parts[-3] == bucket, name
        kind = "table_rows" if outcome == "kept_as_tables" else "transactions"
        assert entry["row_kind"] == kind, name
        rows = _log_rows(db, svc.inbox_dir / name)
        if rows:
            assert rows == [(outcome, entry["row_count"])], name
        else:
            assert entry["row_count"] == 0, name

    got = {
        name: (str(e["outcome"]), e.get("error_code"))
        for name, (_, e) in entries.items()
    }
    assert got["checking.pdf"] == ("imported", None)
    assert got["holdings.pdf"] == ("kept_as_tables", None)
    assert got["statement-a.qfx"] == ("imported", None)
    assert got["statement-b.qfx"] == ("already_imported", None)
    assert got["balances-only.ofx"] == (
        "needs_help",
        "no_transactions_balances_loaded",
    )
    assert got["corrupt.ofx"][0] == "needs_help"
    assert got["debit-credit.pdf"] == ("needs_help", "needs_extraction")
    assert got["plain-text.pdf"] == ("unsupported", "import_pdf_no_tables")
    assert got["scanned.pdf"] == ("unsupported", "import_pdf_no_text_layer")
    assert got["notes.xyz"] == ("unsupported", "unsupported_file_type")
    assert got["header-only.csv"][0] == "needs_help"
    assert got["mystery.csv"][0] == "needs_decision"


@pytest.mark.integration
def test_balances_only_ofx_is_failed_names_what_loaded_and_refreshes(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.orchestration.refresh import RefreshResult

    calls: list[object] = []

    def _refresh(database: object) -> RefreshResult:
        calls.append(database)
        return RefreshResult(applied=True, duration_seconds=0.0)

    monkeypatch.setattr("moneybin.orchestration.refresh.refresh", _refresh)
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    (svc.inbox_dir / "balances-only.ofx").write_text(_balances_only_ofx())

    result = svc.sync(year_month="2026-05")

    assert result.processed == []
    [entry] = result.failed
    assert entry["accounts_created"]
    sidecar = yaml.safe_load((svc.root / str(entry["sidecar"])).read_text())
    assert sidecar["error_code"] == "no_transactions_balances_loaded"
    assert "were loaded" in sidecar["message"]
    row = db.execute(f"SELECT COUNT(*) FROM {OFX_BALANCES.full_name}").fetchone()  # noqa: S608  # TableRef constant
    assert row is not None and row[0] > 0
    assert len(calls) == 1


@pytest.mark.integration
def test_a_pdf_statement_dropped_again_is_a_success(
    db: Database, tmp_path: Path
) -> None:
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    source = write_checking_statement_pdf(tmp_path)
    shutil.copy(source, svc.inbox_dir / "checking.pdf")
    svc.sync(year_month="2026-05", refresh=False)
    shutil.copy(source, svc.inbox_dir / "checking.pdf")

    result = svc.sync(year_month="2026-05", refresh=False)

    assert result.failed == []
    [entry] = result.processed
    assert entry["outcome"] == "already_imported"
    assert entry["row_count"] == 0
