"""A read on a profile nobody has imported into says what to do next."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import duckdb
import pytest
from fastmcp.tools import FunctionTool
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.main import app
from moneybin.database import Database, get_database
from moneybin.errors import UserError
from moneybin.mcp.server import init_db, mcp
from moneybin.mcp.tools.accounts import accounts, accounts_balances
from moneybin.mcp.tools.reports import reports
from moneybin.mcp.tools.sql import sql_query
from moneybin.mcp.tools.transactions import transactions
from moneybin.sqlmesh_registry import unbuilt_error


@pytest.fixture()
def unbuilt(
    db: Database, mock_secret_store: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> Path:
    """Point ``get_database`` at an initialized database with no models built."""
    path = db.path
    db.close()
    settings = MagicMock()
    settings.database.path = path
    settings.database.no_auto_upgrade = True
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    monkeypatch.setattr("moneybin.database.SecretStore", lambda: mock_secret_store)
    return path


def _import_one_row() -> None:
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO raw.ofx_accounts (source_account_key, source_file, extracted_at)
            VALUES ('acct-1', 'test.ofx', CURRENT_TIMESTAMP)
            """
        )


@pytest.mark.usefixtures("unbuilt")
class TestUnbuiltReads:
    """Every read surface gives the same answer."""

    @pytest.mark.parametrize(
        ("tool", "arguments"),
        [
            (accounts, {}),
            (accounts_balances, {}),
            (transactions, {}),
            (reports, {"report_id": "core:cash_flow"}),
            (reports, {"report_id": "core:net_worth"}),
            (sql_query, {"query": "SELECT * FROM core.dim_accounts"}),
            (sql_query, {"query": "DESCRIBE core.dim_accounts"}),
        ],
    )
    async def test_mcp_reads_offer_the_import_tools(
        self, tool: MagicMock, arguments: dict[str, str]
    ) -> None:
        response = (await tool(**arguments)).to_dict()

        assert response["error"]["code"] == error_codes.INFRA_DATABASE_NOT_BUILT
        assert [step["tool"] for step in response["recovery_actions"]] == [
            "import_files",
            "import_inbox_sync",
        ]

    @pytest.mark.parametrize(
        "command",
        [
            ["accounts", "list"],
            ["accounts", "balance", "show"],
            ["transactions", "list"],
            ["reports", "cash-flow"],
            ["reports", "net-worth"],
        ],
    )
    def test_cli_reads_name_the_next_command(self, command: list[str]) -> None:
        result = CliRunner().invoke(app, command)

        assert result.exit_code == 1
        assert isinstance(result.exception, SystemExit)
        assert "moneybin import files" in result.stderr
        assert "moneybin demo" in result.stderr

    def test_unprocessed_imports_point_at_refresh(self) -> None:
        _import_one_row()

        with pytest.raises(UserError) as caught, get_database(read_only=True) as db:
            db.execute("SELECT * FROM core.dim_accounts")

        assert caught.value.code == error_codes.INFRA_DATABASE_NOT_BUILT
        assert caught.value.recovery_actions is not None
        assert [step.tool for step in caught.value.recovery_actions] == ["refresh_run"]

    def test_a_previewed_file_is_not_imported_data(self) -> None:
        with get_database(read_only=False) as db:
            db.execute(
                """
                INSERT INTO raw.import_preview_snapshots
                VALUES ('preview-1', 'a,b'::BLOB, CURRENT_TIMESTAMP)
                """
            )

        with get_database(read_only=True) as db:
            error = unbuilt_error(db)

        assert error is not None and error.recovery_actions is not None
        assert "refresh_run" not in [step.tool for step in error.recovery_actions]

    async def test_recovery_actions_name_registered_tools(self) -> None:
        init_db()
        with get_database(read_only=True) as db:
            fresh = unbuilt_error(db)
        _import_one_row()
        with get_database(read_only=True) as db:
            imported = unbuilt_error(db)

        assert fresh is not None and imported is not None
        for step in [
            *(fresh.recovery_actions or []),
            *(imported.recovery_actions or []),
        ]:
            assert isinstance(await mcp.get_tool(step.tool), FunctionTool)


@pytest.mark.usefixtures("unbuilt")
class TestFaultsStayVisible:
    """The empty-profile answer never covers a real fault."""

    @pytest.mark.parametrize("table", ["raw.gone", "app.gone", "core.dim_acounts"])
    def test_a_table_no_model_builds_keeps_its_error(self, table: str) -> None:
        with (
            pytest.raises(duckdb.CatalogException),
            get_database(read_only=True) as db,
        ):
            db.execute(f"SELECT * FROM {table}")  # noqa: S608  # test input

    def test_a_built_profile_missing_one_model_keeps_its_error(self) -> None:
        with get_database(read_only=False) as db:
            db.execute("CREATE TABLE core.fct_transactions (transaction_id VARCHAR)")

        with (
            pytest.raises(duckdb.CatalogException),
            get_database(read_only=True) as db,
        ):
            db.execute("SELECT * FROM core.dim_accounts")
