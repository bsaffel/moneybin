"""The opening and closing balances a PDF statement prints are stored.

``PDFExtractor.extract`` is stubbed with a hand-built ``PdfDocument``, so routing,
reconciliation and the load run for real. All values are made up.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from moneybin.database import Database
from moneybin.extractors.pdf.ir import PdfDocument, PdfTable
from moneybin.metrics.registry import PDF_BALANCES_TOTAL
from moneybin.orchestration.refresh import refresh
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.balance_service import BalanceService
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    ImportResult,
    ImportService,
    PDFNeedsExtractionError,
)
from moneybin.tables import PDF_BALANCES
from tests.import_helpers import import_answering_gate

pytestmark = pytest.mark.integration

_CARD_DISCLOSURES = ["Minimum Payment Due: $25.00", "Credit Limit: $10,000"]


def _statement(
    *,
    opening: str,
    closing: str,
    rows: list[tuple[str, str]],
    period: tuple[str, ...] = (
        "Statement Period: 01/01/2025",
        "To: 01/31/2025",
    ),
    extra: tuple[str, ...] = (),
) -> PdfDocument:
    cells = [
        [f"01/{10 + i:02d}/2025", description, amount]
        for i, (description, amount) in enumerate(rows)
    ]
    return PdfDocument(
        source_file="stmt.pdf",
        text_lines=[
            "Chase Bank Statement",
            "Account Number: 1234",
            *period,
            opening,
            closing,
            *extra,
            "Date  Description  Amount",
            *("  ".join(row) for row in cells),
            "Total:",
        ],
        tables=[PdfTable(page=1, header=["Date", "Description", "Amount"], rows=cells)],
    )


def _checking(**overrides: Any) -> PdfDocument:
    fields: dict[str, Any] = {
        "opening": "Beginning Balance: $1000.00",
        "closing": "Ending Balance: $1250.00",
        "rows": [("Coffee Shop", "-50.00"), ("Paycheck", "300.00")],
    }
    return _statement(**(fields | overrides))


def _card(**overrides: Any) -> PdfDocument:
    fields: dict[str, Any] = {
        "opening": "Previous Balance: $500.00",
        "closing": "New Balance: $100.00",
        "rows": [("Coffee Shop", "100.00"), ("Payment", "-500.00")],
        "extra": tuple(_CARD_DISCLOSURES),
    }
    return _statement(**(fields | overrides))


def _import(
    db: Database,
    tmp_path: Path,
    doc: PdfDocument,
    request: ImportRequest | None = None,
    *,
    content: bytes = b"fake",
) -> ImportResult:
    pdf = tmp_path / "statement.pdf"
    pdf.write_bytes(b"%PDF-1.4 " + content)
    with patch(
        "moneybin.extractors.pdf.extractor.PDFExtractor.extract", return_value=doc
    ):
        return import_answering_gate(ImportService(db), pdf, request, refresh=False)


def _balances(db: Database) -> list[tuple[date, Decimal, str]]:
    return db.execute(
        f"SELECT balance_date, balance, balance_kind FROM {PDF_BALANCES.full_name} "  # noqa: S608  # TableRef constant
        "ORDER BY balance_date"
    ).fetchall()


def _metric(outcome: str) -> float:
    return PDF_BALANCES_TOTAL.labels(outcome=outcome)._value.get()  # pyright: ignore[reportPrivateUsage]  # prometheus exposes no public read


def test_checking_statement_stores_opening_and_closing(
    db: Database, tmp_path: Path
) -> None:
    assert _balances(db) == []
    recorded = _metric("recorded")

    result = _import(db, tmp_path, _checking())

    assert result.transactions == 2
    assert _balances(db) == [
        (date(2024, 12, 31), Decimal("1000.00"), "opening"),
        (date(2025, 1, 31), Decimal("1250.00"), "closing"),
    ]
    assert _metric("recorded") == recorded + 2
    # Same identity triple as the account row, so the two join.
    matched = db.execute(
        "SELECT COUNT(*) FROM raw.pdf_balances AS b "
        "JOIN raw.tabular_accounts AS a "
        "USING (source_account_key, source_type, source_origin) "
        "WHERE b.import_id = ? AND b.source_type = 'pdf' "
        "AND b.source_file = a.source_file",
        [result.import_id],
    ).fetchone()
    assert matched == (2,)


def test_card_statement_stores_amounts_owed_as_negative(
    db: Database, tmp_path: Path
) -> None:
    _import(db, tmp_path, _card(), ImportRequest(confirm=True))

    assert [(balance, kind) for _, balance, kind in _balances(db)] == [
        (Decimal("-500.00"), "opening"),
        (Decimal("-100.00"), "closing"),
    ]


def test_sign_override_stores_the_balances_as_printed(
    db: Database, tmp_path: Path
) -> None:
    _import(db, tmp_path, _card(), ImportRequest(sign="negative_is_expense"))

    assert [balance for _, balance, _ in _balances(db)] == [
        Decimal("500.00"),
        Decimal("100.00"),
    ]


def test_sign_override_that_changes_what_cr_means_stores_nothing(
    db: Database, tmp_path: Path
) -> None:
    """CR flips with the convention, and the flipped pair no longer adds up."""
    doc = _card(
        opening="Previous Balance: $500.00 CR",
        closing="New Balance: $900.00 CR",
    )
    skipped = _metric("unreadable_sign")

    result = _import(db, tmp_path, doc, ImportRequest(sign="negative_is_expense"))

    assert result.transactions == 2
    assert _balances(db) == []
    assert _metric("unreadable_sign") == skipped + 2


@pytest.mark.parametrize(
    ("period", "kinds"),
    [
        (("To: 01/31/2025",), ["closing"]),
        (("Statement Period: 01/01/2025",), ["opening"]),
        ((), []),
    ],
)
def test_a_balance_without_its_period_date_is_skipped(
    db: Database, tmp_path: Path, period: tuple[str, ...], kinds: list[str]
) -> None:
    result = _import(db, tmp_path, _checking(period=period))

    assert result.transactions == 2
    assert [kind for _, _, kind in _balances(db)] == kinds


def test_a_statement_that_does_not_reconcile_stores_nothing(
    db: Database, tmp_path: Path
) -> None:
    with pytest.raises(PDFNeedsExtractionError):
        _import(db, tmp_path, _checking(closing="Ending Balance: $9999.00"))

    assert _balances(db) == []


def test_a_failed_import_leaves_no_balances(db: Database, tmp_path: Path) -> None:
    ingest = db.ingest_dataframe
    written: list[str] = []

    def fail_after_balances(table: str, *args: Any, **kwargs: Any) -> None:
        ingest(table, *args, **kwargs)
        if table == PDF_BALANCES.full_name:
            written.append(table)
            raise RuntimeError("boom")

    with (
        patch.object(db, "ingest_dataframe", side_effect=fail_after_balances),
        pytest.raises(RuntimeError, match="boom"),
    ):
        _import(db, tmp_path, _checking())

    assert written
    assert _balances(db) == []


def _owners(db: Database) -> set[str]:
    return {
        row[0]
        for row in db.execute(
            f"SELECT import_id FROM {PDF_BALANCES.full_name}"  # noqa: S608  # TableRef constant
        ).fetchall()
    }


def test_reimport_is_a_no_op_and_revert_allows_recording_again(
    db: Database, tmp_path: Path
) -> None:
    first = _import(db, tmp_path, _checking())
    again = _import(db, tmp_path, _checking(), ImportRequest(force=True))
    assert again.import_id != first.import_id
    assert len(_balances(db)) == 2
    assert _owners(db) == {first.import_id}

    for result in (again, first):
        assert result.import_id is not None
        ImportService(db).revert_confirmed(result.import_id, verify=lambda _live: None)
    assert _balances(db) == []

    _import(db, tmp_path, _checking())
    assert len(_balances(db)) == 2


def test_forced_rerun_records_nothing_it_could_not_revert(
    db: Database, tmp_path: Path
) -> None:
    _import(db, tmp_path, _checking())
    # A statement imported before balances were stored.
    db.execute(f"DELETE FROM {PDF_BALANCES.full_name}")  # noqa: S608  # TableRef constant

    _import(db, tmp_path, _checking(), ImportRequest(force=True))

    assert _balances(db) == []


def test_new_rows_at_the_same_path_keep_the_first_balances(
    db: Database, tmp_path: Path
) -> None:
    first = _import(db, tmp_path, _checking())
    other_rows = _checking(rows=[("Bookshop", "-20.00"), ("Refund", "270.00")])

    _import(db, tmp_path, other_rows, ImportRequest(force=True))

    assert len(_balances(db)) == 2
    assert _owners(db) == {first.import_id}


def _core_balances(db: Database) -> list[tuple[date, Decimal, str]]:
    return db.execute(
        "SELECT balance_date, balance, source_type FROM core.fct_balances "
        "ORDER BY balance_date"
    ).fetchall()


def _daily(db: Database, on: date) -> tuple[Decimal, str | None]:
    row = db.execute(
        "SELECT balance, observation_source FROM core.fct_balances_daily "
        "WHERE balance_date = ?",
        [on],
    ).fetchone()
    assert row is not None
    return row[0], row[1]


def _account_ids(db: Database) -> set[str]:
    rows = db.execute("SELECT account_id FROM core.fct_balances").fetchall()
    return {str(row[0]) for row in rows}


@pytest.mark.parametrize(
    ("doc", "extra", "opening", "closing", "assets", "liabilities"),
    [
        (_checking, [], "1000.00", "1250.00", "1250.00", "0.00"),
        (_card, _CARD_DISCLOSURES, "-500.00", "-100.00", "0.00", "-100.00"),
    ],
    ids=["checking", "card"],
)
def test_statement_balances_reach_net_worth(
    db: Database,
    tmp_path: Path,
    doc: Callable[..., PdfDocument],
    extra: list[str],
    opening: str,
    closing: str,
    assets: str,
    liabilities: str,
) -> None:
    ProfileSettingsRepo(db).set_home_currency("USD", actor="system")
    statement = doc(extra=("Currency: USD", *extra))
    _import(db, tmp_path, statement, ImportRequest(confirm=True))

    refresh(db, steps=["transform"])

    assert _core_balances(db) == [
        (date(2024, 12, 31), Decimal(opening), "pdf"),
        (date(2025, 1, 31), Decimal(closing), "pdf"),
    ]
    assert _daily(db, date(2025, 1, 31)) == (Decimal(closing), "pdf")
    row = db.execute(
        "SELECT total_assets, total_liabilities FROM reports.net_worth "
        "WHERE balance_date = DATE '2025-01-31'"
    ).fetchone()
    assert row == (Decimal(assets), Decimal(liabilities))


def test_a_typed_in_balance_beats_the_statement(db: Database, tmp_path: Path) -> None:
    _import(db, tmp_path, _checking())
    refresh(db, steps=["transform"])
    (account_id,) = _account_ids(db)
    BalanceService(db).assert_balance(
        account_id, date(2025, 1, 31), Decimal("1300.00"), actor="cli"
    )

    refresh(db, steps=["transform"])

    assert _daily(db, date(2025, 1, 31)) == (Decimal("1300.00"), "assertion")


def test_the_same_statement_from_two_paths_is_one_observation(
    db: Database, tmp_path: Path
) -> None:
    _import(db, tmp_path, _checking())
    refresh(db, steps=["transform"])
    (account_id,) = _account_ids(db)
    other = tmp_path / "other"
    other.mkdir()
    # A bank's second download of one statement differs in bytes.
    _import(
        db,
        other,
        _checking(),
        ImportRequest(confirm=True, account=account_id),
        content=b"second download",
    )
    assert len(_balances(db)) == 4, "both copies must be stored to test this"

    refresh(db, steps=["transform"])

    assert [row[0] for row in _core_balances(db)] == [
        date(2024, 12, 31),
        date(2025, 1, 31),
    ]


def test_revert_removes_the_balances_from_core(db: Database, tmp_path: Path) -> None:
    result = _import(db, tmp_path, _checking())
    refresh(db, steps=["transform"])
    assert len(_core_balances(db)) == 2
    assert result.import_id is not None

    ImportService(db).revert_confirmed(result.import_id, verify=lambda _plan: None)
    refresh(db, steps=["transform"])

    assert _core_balances(db) == []


def test_an_account_merge_moves_the_balances(db: Database, tmp_path: Path) -> None:
    _import(db, tmp_path, _checking())
    refresh(db, steps=["transform"])
    (absorbed,) = _account_ids(db)
    survivor = "acct_survivor01"
    AccountLinksRepo(db).insert(
        link_id="lnk_survivor",
        account_id=survivor,
        ref_kind="source_native",
        ref_value="survivor-key",
        source_type="ofx",
        source_origin="made_up_bank",
        decided_by="user",
        actor="cli",
    )
    AccountLinkDecisionsRepo(db).insert(
        decision_id="dec_merge",
        provisional_account_id=absorbed,
        candidate_account_id=survivor,
        confidence_score=None,
        match_signals={},
        decided_by="auto",
        match_reason=None,
        actor="system",
    )
    AccountLinksService(db, actor="cli").set("dec_merge", target_account_id=survivor)

    refresh(db, steps=["transform"])

    assert _account_ids(db) == {survivor}
