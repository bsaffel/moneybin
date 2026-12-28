"""An inbox run refreshes exactly when a file loaded transactions.

These run the real drain because the defect is only visible in core: a PDF
statement's rows were saved to raw and no refresh followed.
"""

from __future__ import annotations

import shutil
from collections.abc import Generator
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.services.inbox_service import InboxService
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings
from tests.moneybin.pdf_statement_fixtures import (
    write_checking_statement_pdf,
    write_holdings_pdf,
)

pytestmark = pytest.mark.integration


@pytest.fixture()
def pipeline_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"
    path = tmp_path / "inbox.duckdb"
    settings = MagicMock()
    settings.database.path = path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    db = Database(path, secret_store=secret_store, read_only=False)
    yield db
    db.close()


def _inbox(db: Database, tmp_path: Path, source: Path) -> InboxService:
    """Return an inbox holding only ``source``."""
    service = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    service.ensure_layout()
    shutil.copy(source, service.inbox_dir)
    return service


def test_a_pdf_statement_alone_reaches_core(
    pipeline_db: Database, tmp_path: Path
) -> None:
    service = _inbox(pipeline_db, tmp_path, write_checking_statement_pdf(tmp_path))

    result = service.sync()

    assert [entry["transactions"] for entry in result.processed] == [2]
    assert result.transforms_error is None
    # The statement holds a -50.00 debit and a +150.00 credit.
    row = pipeline_db.execute(
        "SELECT COUNT(*), SUM(amount) FROM core.fct_transactions"
    ).fetchone()
    assert row == (2, Decimal("100.00"))


def test_a_pdf_without_transactions_does_not_refresh(
    pipeline_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spy = MagicMock()
    monkeypatch.setattr("moneybin.orchestration.refresh.refresh", spy)
    service = _inbox(pipeline_db, tmp_path, write_holdings_pdf(tmp_path))

    result = service.sync()

    assert len(result.processed) == 1
    spy.assert_not_called()
