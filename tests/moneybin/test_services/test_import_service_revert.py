"""Tests for ImportService.plan_revert and ImportService.revert_confirmed.

Covers the full response envelope (``reverted``, ``not_found``,
``already_reverted``, ``unsupported``, ``superseded``) across OFX and
tabular source_types. ``not_found`` ships with a ``reason`` field.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

from moneybin.database import Database
from moneybin.repositories.import_log_repo import REVERT_TABLES, ImportLogRepo
from moneybin.services.import_service import ImportService
from moneybin.services.investment_service import InvestmentService
from tests.moneybin.db_helpers import create_core_tables, spy_restate


def test_revert_unknown_import_id_returns_not_found(db: Database) -> None:
    """Reverting an unknown import_id returns status='not_found'."""
    result = ImportService(db).revert_confirmed(
        "00000000-0000-0000-0000-000000000000", verify=lambda _live: None
    )
    assert result["status"] == "not_found"


def test_revert_already_reverted_returns_already_reverted(db: Database) -> None:
    """Reverting an already-reverted batch returns status='already_reverted'."""
    import_id = ImportLogRepo(db).begin_import(
        source_file="/tmp/test.csv",  # noqa: S108  # test fixture path
        source_type="csv",
        source_origin="tiller",
        account_names=["checking"],
    )
    ImportLogRepo(db).finalize_import(
        import_id,
        status="complete",
        rows_total=0,
        rows_imported=0,
        outcome="imported",
    )
    # First revert flips status; the second is the one we're asserting on.
    ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)
    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)
    assert result == {"status": "already_reverted"}


def test_revert_tabular_deletes_matching_rows_and_marks_reverted(
    db: Database,
) -> None:
    """Revert deletes raw.tabular_* rows for the import_id and flips status."""
    import_id = ImportLogRepo(db).begin_import(
        source_file="/tmp/test.csv",  # noqa: S108  # test fixture path
        source_type="csv",
        source_origin="tiller",
        account_names=["checking"],
    )
    db.execute(
        """
        INSERT INTO raw.tabular_transactions (
            transaction_id, source_account_key, transaction_date, amount, description,
            source_file, source_type, source_origin, import_id
        ) VALUES
            (?, ?, ?, ?, ?, ?, ?, ?, ?),
            (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            "csv_t1",
            "checking",
            "2026-01-01",
            "-10.00",
            "X",
            "/tmp/test.csv",  # noqa: S108  # test fixture path
            "csv",
            "tiller",
            import_id,
            "csv_t2",
            "checking",
            "2026-01-02",
            "-20.00",
            "Y",
            "/tmp/test.csv",  # noqa: S108  # test fixture path
            "csv",
            "tiller",
            import_id,
        ],
    )
    ImportLogRepo(db).finalize_import(
        import_id,
        status="complete",
        rows_total=2,
        rows_imported=2,
        outcome="imported",
    )

    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)

    assert result["status"] == "reverted"
    assert result["rows_deleted"] == 2
    remaining = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions WHERE import_id = ?",
        [import_id],
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 0
    status_row = db.execute(
        "SELECT status FROM app.import_log WHERE import_id = ?", [import_id]
    ).fetchone()
    assert status_row is not None
    assert status_row[0] == "reverted"


def test_revert_manual_investment_deletes_rows_not_orphaned(db: Database) -> None:
    """Reverting a manual investment batch deletes its raw investment rows.

    ``InvestmentService.record_event`` writes via import_log with
    source_type='manual', so revert must clear raw.manual_investment_transactions
    (added to REVERT_TABLES['manual']) — not leave the rows orphaned into
    core.fct_investment_transactions with the batch marked reverted.
    """
    from tests.moneybin.test_investments.comparison_helpers import seed_account_metadata

    create_core_tables(db)
    seed_account_metadata(db, "acct_brokerage", currency="USD")
    db.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, account_type, institution_name, source_type)
        VALUES ('acct_brokerage', 'investment', 'Fidelity', 'manual')
        """
    )
    svc = InvestmentService(db)
    svc.upsert_security(
        security_id="sec_aapl",
        name="Apple Inc.",
        security_type="equity",
        ticker="AAPL",
        actor="cli",
    )
    svc.record_event(
        account_ref="acct_brokerage",
        security_ref="AAPL",
        type_="buy",
        subtype=None,
        trade_date=date(2024, 1, 15),
        quantity=Decimal("10"),
        price=Decimal("150.00"),
        amount=Decimal("-1500.00"),
        fees=None,
        acquired=None,
        basis=None,
        currency_code="USD",
        description=None,
        actor="cli",
        created_by="cli",
    )

    import_id_row = db.execute(
        "SELECT DISTINCT import_id FROM raw.manual_investment_transactions"
    ).fetchone()
    assert import_id_row is not None
    import_id = import_id_row[0]

    pre = db.execute(
        "SELECT COUNT(*) FROM raw.manual_investment_transactions WHERE import_id = ?",
        [import_id],
    ).fetchone()
    assert pre is not None
    assert pre[0] == 1

    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)

    assert result["status"] == "reverted"
    assert result["rows_deleted"] == 1
    remaining = db.execute(
        "SELECT COUNT(*) FROM raw.manual_investment_transactions WHERE import_id = ?",
        [import_id],
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 0
    status_row = db.execute(
        "SELECT status FROM app.import_log WHERE import_id = ?", [import_id]
    ).fetchone()
    assert status_row is not None
    assert status_row[0] == "reverted"


def test_revert_stuck_investment_import_not_superseded_by_cash_batch(
    db: Database,
) -> None:
    """A stuck (zero-row) investment import isn't superseded by a cash batch.

    Both domains share ``source_type='manual'``; before ``allocate_import_log``
    namespaced its synthetic ``source_file`` key by ``format_name``
    (``manual_investment_entry`` vs ``manual_entry``), they collided on the
    exact same key, and revert()'s superseded-lookup (which fires when
    rows_to_delete == 0 — e.g. a crash between allocate_import_log and the
    write transaction's commit) could cross-match a batch from the other
    domain.
    """
    stuck_investment_import_id = ImportService(db).allocate_import_log(
        source_type="manual",
        format_name="manual_investment_entry",
        actor="cli",
    )
    # Backdate so the later cash batch is unambiguously "started_at >" —
    # removes flakiness from timestamp-resolution ties, without faking the
    # outcome under test (revert() still runs its real query).
    db.execute(
        "UPDATE app.import_log SET started_at = CURRENT_TIMESTAMP - INTERVAL '1 hour' "
        "WHERE import_id = ?",
        [stuck_investment_import_id],
    )
    cash_import_id = ImportService(db).allocate_import_log(
        source_type="manual",
        format_name="manual_entry",
        actor="cli",
    )
    ImportLogRepo(db).finalize_import(
        cash_import_id,
        status="complete",
        rows_total=1,
        rows_imported=1,
        outcome="imported",
    )

    result = ImportService(db).revert_confirmed(
        stuck_investment_import_id, verify=lambda _live: None
    )

    assert result["status"] == "reverted"
    assert result["rows_deleted"] == 0


def test_plan_revert_reports_counts_without_deleting_anything(db: Database) -> None:
    """Planning is read-only — the rows it counts must still be there after."""
    import_id = ImportLogRepo(db).begin_import(
        source_file="/tmp/plan.csv",  # noqa: S108  # test fixture path
        source_type="csv",
        source_origin="tiller",
        account_names=["checking"],
    )
    db.execute(
        """
        INSERT INTO raw.tabular_transactions (
            transaction_id, source_account_key, transaction_date, amount, description,
            source_file, source_type, source_origin, import_id
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        [
            "csv_plan_1",
            "checking",
            "2026-01-01",
            "-10.00",
            "X",
            "/tmp/plan.csv",  # noqa: S108  # test fixture path
            "csv",
            "tiller",
            import_id,
        ],
    )
    ImportLogRepo(db).finalize_import(
        import_id,
        status="complete",
        rows_total=1,
        rows_imported=1,
        outcome="imported",
    )

    plan = ImportService(db).plan_revert(import_id)

    assert plan.revertable
    assert plan.rows_to_delete == 1
    assert plan.blast_radius["total_rows"] == 1
    remaining = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions WHERE import_id = ?",
        [import_id],
    ).fetchone()
    assert remaining is not None
    assert remaining[0] == 1
    status = db.execute(
        "SELECT status FROM app.import_log WHERE import_id = ?", [import_id]
    ).fetchone()
    assert status is not None
    assert status[0] == "complete"


def test_plan_revert_of_unknown_batch_is_not_revertable(db: Database) -> None:
    """A no-op outcome is still a plan, so callers can refuse without prompting."""
    plan = ImportService(db).plan_revert("00000000-0000-0000-0000-000000000000")

    assert not plan.revertable
    assert plan.outcome == "not_found"
    assert plan.as_result()["status"] == "not_found"


def _rows_left(db: Database, import_id: str) -> int:
    row = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions WHERE import_id = ?",
        [import_id],
    ).fetchone()
    return int(row[0]) if row else -1


def _complete_tabular_batch(db: Database, *, rows: int = 1) -> str:
    """A complete csv batch holding ``rows`` raw rows (0 for an empty batch)."""
    import_id = ImportLogRepo(db).begin_import(
        source_file="/tmp/test.csv",  # noqa: S108  # test fixture path
        source_type="csv",
        source_origin="tiller",
        account_names=["checking"],
    )
    for n in range(rows):
        db.execute(
            """
            INSERT INTO raw.tabular_transactions (
                transaction_id, source_account_key, transaction_date, amount, description,
                source_file, source_type, source_origin, import_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                f"csv_restate_{n}",
                "checking",
                "2026-01-01",
                "-10.00",
                "X",
                "/tmp/test.csv",  # noqa: S108  # test fixture path
                "csv",
                "tiller",
                import_id,
            ],
        )
    ImportLogRepo(db).finalize_import(
        import_id,
        status="complete",
        rows_total=rows,
        rows_imported=rows,
        outcome="imported",
    )
    return import_id


def test_revert_restates_the_tables_it_deleted_from_after_the_commit(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The materialized merges read ``raw.tabular_*``.

    Without a restate the reverted rows stay in every report until the next
    refresh, while the receipt says the import is gone.
    """
    import_id = _complete_tabular_batch(db)
    calls = spy_restate(monkeypatch, lambda: _rows_left(db, import_id))

    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)

    assert result["status"] == "reverted"
    assert calls == [(tuple(REVERT_TABLES["csv"]), "import revert", 0)]


def test_a_revert_of_an_empty_batch_restates_nothing(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A complete batch can hold zero rows (``on_conflict='ignore'`` siblings).

    Reverting it changes no model input, so a multi-second rebuild would buy
    nothing.
    """
    import_id = _complete_tabular_batch(db, rows=0)
    calls = spy_restate(monkeypatch, lambda: _rows_left(db, import_id))

    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)

    assert result == {"status": "reverted", "rows_deleted": 0}
    assert calls == []


def test_an_already_reverted_batch_restates_nothing(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    import_id = _complete_tabular_batch(db)
    ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)
    calls = spy_restate(monkeypatch, lambda: _rows_left(db, import_id))

    result = ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)

    assert result == {"status": "already_reverted"}
    assert calls == []
