"""Tests for the deterministic pdfplumber front-end (PDFExtractor)."""

from pathlib import Path

import pytest

from moneybin.extractors.pdf.extractor import PDFExtractor


def test_extracts_table_rows_and_text(simple_statement_pdf: Path) -> None:
    doc = PDFExtractor().extract(simple_statement_pdf)
    assert doc.source_file == "simple_statement.pdf"
    # The transaction table is detected; the header + 3 rows survive.
    all_rows = [cells for _page, cells in doc.iter_rows()]
    descriptions = [r.get("Description", "") for r in all_rows]
    assert any("COFFEE SHOP" in d for d in descriptions)
    assert len(all_rows) == 3
    # Header-block text is captured in text_lines (used by later phases).
    assert any("Account Number" in line for line in doc.text_lines)


def test_extract_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match=r"nope\.pdf"):
        PDFExtractor().extract(tmp_path / "nope.pdf")


def test_to_table_skips_duplicate_headers(caplog: pytest.LogCaptureFixture) -> None:
    from moneybin.extractors.pdf.extractor import (
        _to_table,  # type: ignore[reportPrivateUsage]
    )

    result = _to_table(
        page_no=1,
        raw=[
            ["987654321098", "987654321098", "Amount"],
            ["2024-01-02", "ignored", "10.00"],
        ],
    )
    assert result is None
    assert "duplicate or empty cells" in caplog.text
    assert "987654321098" not in caplog.text  # a header can be statement text


def test_to_table_skips_empty_header_cell() -> None:
    from moneybin.extractors.pdf.extractor import (
        _to_table,  # type: ignore[reportPrivateUsage]
    )

    result = _to_table(
        page_no=1,
        raw=[
            ["Date", "", "Amount"],
            ["2024-01-02", "ignored", "10.00"],
        ],
    )
    assert result is None
