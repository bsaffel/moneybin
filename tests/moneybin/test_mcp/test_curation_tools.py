"""Tests for manual entry, import labels and the audit trail they leave.

Verifies tool registration, envelope shape, and end-to-end happy paths
against an in-process MCP DB. Service-layer correctness is tested
separately under ``tests/moneybin/test_services/``; these tests cover
the MCP wrapper plumbing — coercion, envelope construction, registration.
"""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from fastmcp import FastMCP

from moneybin.database import get_database
from moneybin.mcp.tools.curation import register_curation_tools, transactions_create
from moneybin.mcp.tools.import_tools import import_labels_set
from moneybin.mcp.tools.system import system_audit
from moneybin.mcp.tools.transactions import transactions_annotate
from moneybin.protocol.write_contracts import TagsSet

pytestmark = pytest.mark.usefixtures("mcp_db")


# ---------- helpers ----------


def _seed_transaction(
    transaction_id: str,
    *,
    account_id: str = "ACC001",
    amount: str = "-12.34",
    description: str = "Coffee Shop",
    transaction_date: str = "2026-04-10",
) -> None:
    """Insert one minimal core.fct_transactions row for tests that need a target.

    Opens and closes its own write connection so callers don't hold an open
    connection when the MCP tool runs.
    """
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions (
                transaction_id, account_id, transaction_date, amount,
                amount_absolute, transaction_direction, description,
                transaction_type, is_pending, currency_code, source_type,
                source_extracted_at, loaded_at,
                transaction_year, transaction_month, transaction_day,
                transaction_day_of_week, transaction_year_month,
                transaction_year_quarter
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 'DEBIT', false, 'USD', 'manual',
                      ?, CURRENT_TIMESTAMP, 2026, 4, 10, 3, '2026-04', '2026-Q2')
            """,
            [
                transaction_id,
                account_id,
                transaction_date,
                Decimal(amount),
                abs(Decimal(amount)),
                "expense" if Decimal(amount) < 0 else "income",
                description,
                transaction_date,
            ],
        )


def _seed_import(import_id: str = "IMP_TEST_001") -> str:
    """Insert one app.import_log row that import_labels_set can attach to."""
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.import_log (
                import_id, source_file, source_type, source_origin,
                format_name, account_names, status, rows_total, rows_imported
            ) VALUES (?, 'inline', 'manual', 'manual',
                      'manual', '[]'::JSON, 'complete', 0, 0)
            """,
            [import_id],
        )
    return import_id


# ---------- registration ----------


class TestCurationToolRegistration:
    """All curation tools register against a fresh FastMCP server."""

    @pytest.mark.unit
    async def test_all_tools_register(self) -> None:
        srv = FastMCP("test")
        register_curation_tools(srv)
        names = {t.name for t in await srv._list_tools()}  # pyright: ignore[reportPrivateUsage]
        assert names == {"transactions_create"}


# ---------- transactions_create ----------


class TestTransactionsCreate:
    """Bulk manual entry: atomic batches and validation guards."""

    @pytest.mark.unit
    async def test_bulk_atomic_returns_batch_id_and_results(self, mcp_db: Path) -> None:
        env = (
            await transactions_create(
                transactions=[
                    {
                        "account": "ACC001",
                        "amount": "-4.50",
                        "description": "Coffee",
                        "transaction_date": "2026-03-14",
                    },
                    {
                        "account": "ACC001",
                        "amount": "-10.00",
                        "description": "Lunch",
                        "transaction_date": "2026-03-14",
                    },
                ],
            )
        ).to_dict()
        # ManualBatchPayload has only RECORD_ID fields → Tier.LOW derived sensitivity
        assert env["summary"]["sensitivity"] == "low"
        data: dict[str, Any] = dict(env["data"])
        assert data["batch_id"]
        results: list[dict[str, Any]] = list(data["results"])
        assert len(results) == 2
        assert all("transaction_id" in r for r in results)

    @pytest.mark.unit
    async def test_rejects_size_above_100(self, mcp_db: Path) -> None:
        too_many = [
            {
                "account_id": "ACC001",
                "amount": "-1.00",
                "description": f"x{i}",
                "transaction_date": "2026-03-14",
            }
            for i in range(101)
        ]
        env = (await transactions_create(transactions=too_many)).to_dict()
        assert env.get("error") is not None
        assert "batch size" in env["error"]["message"].lower()


# ---------- import labels ----------


class TestImportLabelsSet:
    """Declarative import-label replacement."""

    @pytest.mark.unit
    async def test_set_labels_returns_canonical_list(self, mcp_db: Path) -> None:
        import_id = _seed_import()

        first = (
            await import_labels_set(import_id=import_id, labels=["q1", "needs-review"])
        ).to_dict()
        assert sorted(first["data"]["labels"]) == ["needs-review", "q1"]

        # Declarative replace.
        second = (
            await import_labels_set(import_id=import_id, labels=["needs-review"])
        ).to_dict()
        assert second["data"]["labels"] == ["needs-review"]


# ---------- audit list ----------


class TestSystemAudit:
    """Audit log query tool."""

    @pytest.mark.unit
    async def test_events_expose_operation_id(self, mcp_db: Path) -> None:
        # MCP surface must carry operation_id like the CLI to_dict path — one
        # MCP call's writes share one op_<uuid4_hex> (REC-PR1 parity).
        _seed_transaction("TXN_AUDIT_OP")
        applied = await transactions_annotate(
            requests=[
                TagsSet(kind="tags_set", transaction_id="TXN_AUDIT_OP", tags=["beta"])
            ]
        )
        operation_id = applied.data.operation_id
        assert re.fullmatch(r"op_[0-9a-f]{32}", str(operation_id))

        listed = await system_audit(view="events")

        assert {
            event["action"]: event["operation_id"]
            for event in listed.to_dict()["data"]["events"]
        }["tag.add"] == operation_id
