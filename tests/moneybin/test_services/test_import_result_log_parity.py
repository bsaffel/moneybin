"""The import result and its ``app.import_log`` row tell one story.

smart-import-recovery.md Requirements 1-3: for every format, the result's count,
row kind and outcome are the log row's.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.services.import_service import (
    ImportResult,
    ImportService,
    PDFNeedsExtractionError,
    PDFNoTablesError,
)
from tests.import_helpers import import_answering_gate
from tests.moneybin.pdf_statement_fixtures import (
    write_checking_statement_pdf,
    write_header_without_rows_pdf,
    write_holdings_pdf,
    write_plain_text_pdf,
)

pytestmark = pytest.mark.integration


def _log_row(db: Database, result: ImportResult) -> dict[str, Any]:
    cursor = db.execute(
        "SELECT * FROM app.import_log WHERE import_id = ?", [result.import_id]
    )
    columns = [c[0] for c in cursor.description]
    row = cursor.fetchone()
    assert row is not None
    return dict(zip(columns, row, strict=True))


def _import(db: Database, kind: str, tmp_path: Path) -> ImportResult:
    service = ImportService(db)
    if kind == "ofx":
        path = Path("tests/fixtures/ofx/sample_minimal.ofx")
    elif kind == "tabular":
        path = Path("tests/fixtures/tabular/standard.csv")
    elif kind == "pdf_table":
        path = write_holdings_pdf(tmp_path)
    else:
        path = write_checking_statement_pdf(tmp_path)
    kwargs: dict[str, Any] = {"refresh": False}
    if kind == "tabular":
        kwargs.update(account_name="Parity Test", confirm=True, auto_accept=True)
    return import_answering_gate(service, path, **kwargs)


@pytest.mark.parametrize(
    ("kind", "row_kind"),
    [
        ("ofx", "transactions"),
        ("tabular", "transactions"),
        ("pdf_transactions", "transactions"),
        ("pdf_table", "table_rows"),
    ],
)
def test_result_and_log_row_agree(
    db: Database, tmp_path: Path, kind: str, row_kind: str
) -> None:
    result = _import(db, kind, tmp_path)
    log = _log_row(db, result)

    assert log["outcome"] == result.outcome
    assert result.row_kind == row_kind
    assert result.row_count == log["rows_imported"] > 0


@pytest.mark.parametrize(
    ("kind", "outcome"),
    [
        ("ofx", "imported"),
        ("tabular", "imported"),
        ("pdf_transactions", "imported"),
        ("pdf_table", "kept_as_tables"),
    ],
)
def test_a_successful_import_logs_its_outcome(
    db: Database, tmp_path: Path, kind: str, outcome: str
) -> None:
    result = _import(db, kind, tmp_path)

    assert result.outcome == outcome
    assert _log_row(db, result)["outcome"] == outcome


@pytest.mark.parametrize(
    ("write_pdf", "error", "outcome"),
    [
        (write_plain_text_pdf, PDFNoTablesError, "unsupported"),
        (write_header_without_rows_pdf, PDFNeedsExtractionError, "needs_help"),
    ],
)
def test_a_pdf_that_cannot_be_stored_logs_why(
    db: Database,
    tmp_path: Path,
    write_pdf: Callable[[Path], Path],
    error: type[Exception],
    outcome: str,
) -> None:
    with pytest.raises(error):
        import_answering_gate(ImportService(db), write_pdf(tmp_path), refresh=False)

    assert db.execute(
        "SELECT status, rows_imported, outcome FROM app.import_log"
    ).fetchall() == [("failed", 0, outcome)]
