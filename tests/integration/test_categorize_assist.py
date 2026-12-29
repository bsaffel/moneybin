"""Integration tests for transactions_categorize_assist MCP tool."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.mcp.tools.transactions_categorize_assist import (
    transactions_categorize_assist,
)
from moneybin.services.categorization import RedactedTransaction
from tests.integration.conftest import make_secret_store as _make_secret_store
from tests.moneybin.db_helpers import link_dim_accounts

pytestmark = pytest.mark.integration


def _make_db(tmp_path: Path) -> tuple[Database, MagicMock]:
    store = _make_secret_store()
    db = Database(tmp_path / "test.duckdb", secret_store=store, read_only=False)
    return db, store


def _seed_uncategorized_transactions(db: Database, count: int = 3) -> None:
    """Create core.fct_transactions with uncategorized rows.

    core.fct_transactions is a SQLMesh VIEW in production, but tests don't run
    SQLMesh, so we create a bare table with the columns the service reads.
    """
    db.execute(  # test input, not executing SQL
        """
        CREATE TABLE IF NOT EXISTS core.fct_transactions (
            transaction_id  VARCHAR PRIMARY KEY,
            account_id      VARCHAR,
            transaction_date DATE,
            description     VARCHAR,
            memo            VARCHAR,
            amount          DECIMAL(18,2),
            source_type     VARCHAR,
            transaction_type VARCHAR,
            check_number    VARCHAR,
            payment_channel VARCHAR,
            is_transfer     BOOLEAN,
            transfer_pair_id VARCHAR
        )
        """
    )
    # app.transaction_categories is the LEFT JOIN target; ensure it exists empty
    db.execute(  # test input, not executing SQL
        """
        CREATE TABLE IF NOT EXISTS app.transaction_categories (
            transaction_id  VARCHAR PRIMARY KEY,
            category        VARCHAR,
            subcategory     VARCHAR,
            categorized_by  VARCHAR
        )
        """
    )
    for i in range(count):
        db.execute(
            """
            INSERT OR REPLACE INTO core.fct_transactions
            (transaction_id, account_id, transaction_date, description, amount, source_type)
            VALUES (?, 'acct_test', '2026-01-01', ?, -10.00, 'csv')
            """,
            [f"txn_assist_{i:03d}", f"MERCHANT STORE {i}"],
        )
    db.execute(
        "CREATE TABLE IF NOT EXISTS core.dim_accounts AS "
        "SELECT 'acct_test' AS account_id"
    )
    link_dim_accounts(db)


def _wire_db_to_assist(monkeypatch: pytest.MonkeyPatch, db: Database) -> None:
    """Patch get_database in the assist tool module to yield the given db without closing it."""
    import moneybin.mcp.tools.transactions_categorize_assist as _mod

    @contextmanager
    def _db_ctx(*_a: object, **_kw: object):
        yield db  # db is loop-invariant; test owns lifecycle

    monkeypatch.setattr(_mod, "get_database", _db_ctx)


def test_assist_row_names_the_scrub_honestly() -> None:
    """The field says what it does: merchant text IS sent, account numbers are not.

    The old name (`description_redacted`) claimed descriptions were withheld
    while shipping "LOWES *", "BUC-EE'S" and "AMAZON" in the clear. The name is
    what an agent reads at tool-selection time, so the lie lived in the
    most-read place.
    """
    row = RedactedTransaction(
        transaction_id="t_1",
        description_scrubbed="AMAZON",
        memo_scrubbed="ON-LINE xxxxxxxxx5648 ON 02-04",
        source_type="ofx",
        transaction_type=None,
        check_number=None,
        is_transfer=False,
        possible_transfer=False,
        transfer_pair_id=None,
        payment_channel=None,
        amount_sign="-",
    )
    wire = asdict(row)
    assert wire["description_scrubbed"] == "AMAZON"
    assert wire["memo_scrubbed"] == "ON-LINE xxxxxxxxx5648 ON 02-04"
    assert "description_redacted" not in wire
    assert "memo_redacted" not in wire


class TestCategorizeAssistMCPTool:
    """Integration tests for the transactions_categorize_assist MCP tool."""

    async def test_returns_envelope_with_redacted_descriptions(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Tool returns envelope; descriptions pass through redact_for_llm."""
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=3)
        _wire_db_to_assist(monkeypatch, db)

        response = await transactions_categorize_assist(limit=10)

        assert response.summary.sensitivity == "medium"
        # CatAssistPayload wraps RedactedTransaction list under `transactions`.
        items = response.data.transactions
        for item in items:
            assert item.transaction_id
            assert hasattr(item, "description_scrubbed")
            assert hasattr(item, "source_type")
            # Confirm no amount/date/account fields exist on RedactedTransaction
            assert not hasattr(item, "amount")
            assert not hasattr(item, "transaction_date")
            assert not hasattr(item, "account_id")

    async def test_action_hints_point_at_commit_tool(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Response actions reference transactions_categorize_commit for commit."""
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=2)
        _wire_db_to_assist(monkeypatch, db)

        response = await transactions_categorize_assist(limit=10)

        assert any("transactions_categorize_commit" in a for a in response.actions)

    async def test_a_cut_batch_reports_the_true_total(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An agent can tell a full batch from the last one."""
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=5)
        _wire_db_to_assist(monkeypatch, db)

        cut = await transactions_categorize_assist(limit=2)
        whole = await transactions_categorize_assist(limit=5)

        assert cut.summary.total_count == 5
        assert cut.summary.returned_count == 2
        assert cut.summary.has_more is True
        assert any("2 of 5" in action for action in cut.actions)
        assert whole.summary.total_count == 5
        assert whole.summary.has_more is False
        assert not any("5 of 5" in action for action in whole.actions)

    async def test_account_filter_does_not_crash(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Passing account_filter scopes results without raising."""
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=5)
        _wire_db_to_assist(monkeypatch, db)

        response = await transactions_categorize_assist(
            limit=10, accounts=["acct_test"]
        )

        # All seeded rows belong to acct_test — full set should be returned
        assert len(response.data.transactions) > 0

    async def test_empty_result_when_no_uncategorized(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Returns an empty data list when all transactions are categorized."""
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=2)
        # Mark all as categorized
        db.execute(
            """
            INSERT INTO app.transaction_categories
            (transaction_id, category, subcategory, categorized_by)
            VALUES ('txn_assist_000', 'Food', 'Coffee', 'user'),
                   ('txn_assist_001', 'Food', 'Coffee', 'user')
            """
        )
        _wire_db_to_assist(monkeypatch, db)

        response = await transactions_categorize_assist(limit=10)

        assert response.data.transactions == []
        assert response.summary.total_count == 0

    async def test_audit_log_written_on_invocation(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """audit_log emits a structured INFO entry with counts but no content."""
        import logging

        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=3)
        _wire_db_to_assist(monkeypatch, db)

        with caplog.at_level(logging.INFO, logger="moneybin.privacy.sensitivity"):
            await transactions_categorize_assist(limit=5)

        audit_entries = [r for r in caplog.records if "audit:" in r.message]
        assert len(audit_entries) == 1
        entry_msg = audit_entries[0].message
        assert "transactions_categorize_assist" in entry_msg
        assert "txn_count" in entry_msg
        # Confirm no per-record content leaked into the audit entry
        assert "description" not in entry_msg
        assert "MERCHANT" not in entry_msg

    async def test_flags_transfer_typed_rows_without_a_confirmed_leg(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        db, _store = _make_db(tmp_path)
        _seed_uncategorized_transactions(db, count=4)
        for i, (kind, paired) in enumerate([
            ("XFER", False),
            ("XFER", True),
            ("Transfer", False),
            ("DEBIT", False),
        ]):
            db.execute(
                "UPDATE core.fct_transactions SET transaction_type = ?, "
                "is_transfer = ? WHERE transaction_id = ?",
                [kind, paired, f"txn_assist_{i:03d}"],
            )
        _wire_db_to_assist(monkeypatch, db)

        response = await transactions_categorize_assist(limit=10)

        flagged = {
            r.transaction_id for r in response.data.transactions if r.possible_transfer
        }
        assert flagged == {"txn_assist_000", "txn_assist_002"}
        assert any("2 row(s) have possible_transfer" in a for a in response.actions)
        db.close()
