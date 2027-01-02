"""The built-in app exports land with each row's own account and sign."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from tests.import_helpers import import_answering_gate

_FIXTURES = Path(__file__).parent.parent / "fixtures" / "tabular"


@pytest.mark.integration
@pytest.mark.slow
@pytest.mark.parametrize("name", ["mint", "ynab"])
def test_an_app_export_keeps_each_account_and_sign(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    store = MagicMock()
    store.get_key.return_value = "builtin-format-key-0123456789abcdef"
    db_path = tmp_path / "builtin_format.duckdb"
    settings = MagicMock()
    settings.database.path = db_path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    db = Database(db_path, secret_store=store, read_only=False)

    import_answering_gate(
        ImportService(db),
        _FIXTURES / f"{name}.csv",
        ImportRequest(confirm=True),
        refresh=True,
        actor_kind="human",
    )

    rows = db.execute(
        """
        SELECT a.account_name, t.amount
        FROM core.fct_transactions t
        JOIN core.dim_accounts a USING (account_id)
        ORDER BY t.transaction_date
        """
    ).fetchall()
    assert rows == [
        ("Everyday Checking", Decimal("-82.40")),
        ("Everyday Checking", Decimal("2500.00")),
        ("Travel Card", Decimal("-4.75")),
    ]
