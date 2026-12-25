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
from moneybin.services.import_request import ImportRequest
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
    request = (
        ImportRequest(new_account="Parity Test", confirm=True)
        if kind == "tabular"
        else ImportRequest()
    )
    return import_answering_gate(service, path, request, refresh=False)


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


_BALANCE_ONLY_OFX = """OFXHEADER:100
DATA:OFXSGML
VERSION:102
SECURITY:NONE
ENCODING:USASCII
CHARSET:1252
COMPRESSION:NONE
OLDFILEUID:NONE
NEWFILEUID:NONE

<OFX>
<SIGNONMSGSRSV1>
<SONRS>
<STATUS><CODE>0</CODE><SEVERITY>INFO</SEVERITY></STATUS>
<DTSERVER>20260115120000</DTSERVER>
<LANGUAGE>ENG</LANGUAGE>
<FI><ORG>SAMPLE BANK</ORG><FID>9999</FID></FI>
</SONRS>
</SIGNONMSGSRSV1>
<BANKMSGSRSV1>
<STMTTRNRS>
<TRNUID>0</TRNUID>
<STATUS><CODE>0</CODE><SEVERITY>INFO</SEVERITY></STATUS>
<STMTRS>
<CURDEF>USD</CURDEF>
<BANKACCTFROM><BANKID>123456789</BANKID><ACCTID>1111</ACCTID><ACCTTYPE>CHECKING</ACCTTYPE></BANKACCTFROM>
<BANKTRANLIST>
<DTSTART>20260101</DTSTART><DTEND>20260131</DTEND>
</BANKTRANLIST>
<LEDGERBAL><BALAMT>1487.50</BALAMT><DTASOF>20260131120000</DTASOF></LEDGERBAL>
</STMTRS>
</STMTTRNRS>
</BANKMSGSRSV1>
</OFX>
"""


def test_an_ofx_without_transactions_logs_needs_help(
    db: Database, tmp_path: Path
) -> None:
    """Accounts and balances alone are not an import, matching tabular and PDF."""
    path = tmp_path / "balance-only.ofx"
    path.write_text(_BALANCE_ONLY_OFX, encoding="utf-8")

    result = import_answering_gate(ImportService(db), path, refresh=False)
    log = _log_row(db, result)

    assert result.accounts == 1
    assert result.row_count == log["rows_imported"] == 0
    assert result.outcome == log["outcome"] == "needs_help"
