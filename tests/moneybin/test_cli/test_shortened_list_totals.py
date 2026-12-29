"""A list cut by its limit reports the true total, not the rows it returned."""

from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.database import Database
from moneybin.privacy.log import build_tool_call_event, write_privacy_event
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services.transaction_service import TransactionService
from tests.moneybin.test_cli._curation_helpers import make_curation_db, patch_db


@pytest.fixture()
def db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    database = make_curation_db(tmp_path)
    patch_db(monkeypatch, database)

    @contextmanager
    def _open(*_args: object, **_kwargs: object) -> Generator[Database, None, None]:
        yield database

    for module in (
        "moneybin.database",
        "moneybin.cli.commands.transactions.categorize",
        "moneybin.cli.commands.transactions.categorize.export",
    ):
        monkeypatch.setattr(f"{module}.get_database", _open)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: tmp_path / "privacy_log",
    )
    yield database
    database.close()


def _add_transactions(db: Database, *ids: str, account_id: str = "A1") -> None:
    for transaction_id in ids:
        db.execute(
            """
            INSERT INTO core.fct_transactions
            SELECT * REPLACE (? AS transaction_id, ? AS account_id)
            FROM core.fct_transactions WHERE transaction_id = 'T1'
            """,
            [transaction_id, account_id],
        )


def _summary(runner: CliRunner, *args: str) -> tuple[int, int, bool]:
    result = runner.invoke(app, [*args, "--output", "json"])
    assert result.exit_code == 0, result.output
    summary = json.loads(result.stdout)["summary"]
    return summary["total_count"], summary["returned_count"], summary["has_more"]


def _text(runner: CliRunner, *args: str) -> str:
    result = runner.invoke(app, [*args, "--no-pager"])
    assert result.exit_code == 0, result.output
    return " ".join(result.stdout.split())


def test_audit_lists_report_every_matching_event(
    runner: CliRunner, db: Database
) -> None:
    _add_transactions(db, "T2")
    notes = TransactionService(db)
    for text in ("a", "b", "c"):
        notes.add_note("T1", text, actor="cli")
    notes.add_note("T2", "d", actor="mcp")

    # Every filter narrows the total as it narrows the rows.
    for command in (
        ("system", "audit", "list", "--action", "note.%", "--actor", "cli"),
        ("system", "audit", "history", "--domain", "note", "--actor", "cli"),
        ("transactions", "audit", "T1"),
    ):
        assert _summary(runner, *command, "--limit", "2") == (3, 2, True), command
        assert _summary(runner, *command, "--limit", "3") == (3, 3, False), command
        assert "2 of 3" in _text(runner, *command, "--limit", "2")


def test_privacy_log_reports_every_matching_event(
    runner: CliRunner, db: Database
) -> None:
    for actor in ("mcp.a", "mcp.a", "mcp.a", "mcp.b"):
        write_privacy_event(
            build_tool_call_event(
                actor=actor, sensitivity="low", classes_returned=[], row_count=1
            )
        )

    command = ("privacy", "log", "--actor", "mcp.a")
    assert _summary(runner, *command, "--last", "2") == (3, 2, True)
    assert "Showing last 2 of 3 events (actor=mcp.a)" in _text(
        runner, *command, "--last", "2"
    )


def test_import_history_reports_every_import(runner: CliRunner, db: Database) -> None:
    imports = ImportLogRepo(db)
    ids = [
        imports.begin_import(
            source_file=f"/data/{index}.csv",
            source_type="csv",
            source_origin="bank",
            account_names=["Checking"],
        )
        for index in range(3)
    ]

    assert _summary(runner, "import", "history", "--limit", "2") == (3, 2, True)
    assert _summary(runner, "import", "history", "--import-id", ids[0]) == (1, 1, False)
    assert "Latest 2 of 3 import(s)" in _text(
        runner, "import", "history", "--limit", "2"
    )


def test_accounts_resolve_reports_every_match(runner: CliRunner, db: Database) -> None:
    for account_id in ("B1", "B2", "B3"):
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, account_name) VALUES (?, ?)",
            [account_id, f"Savings {account_id}"],
        )

    command = ("accounts", "resolve", "savings")
    assert _summary(runner, *command, "--limit", "2") == (3, 2, True)
    assert "Showing 2 of 3 matches." in _text(runner, *command, "--limit", "2")
    assert "Showing" not in _text(runner, *command)


@pytest.mark.parametrize("pending_only", [(), ("--pending-only",)])
def test_categorize_pending_reports_every_waiting_transaction(
    runner: CliRunner, db: Database, pending_only: tuple[str, ...]
) -> None:
    _add_transactions(db, "T2", "T3")
    db.execute("INSERT INTO core.dim_accounts (account_id) VALUES ('A2')")
    _add_transactions(db, "T4", account_id="A2")

    command = ("transactions", "categorize", "pending", *pending_only)
    assert _summary(runner, *command, "--limit", "2") == (4, 2, True)
    assert _summary(runner, *command, "--limit", "2", "--account", "A1") == (3, 2, True)
    assert _summary(runner, *command, "--limit", "2", "--min-amount", "500") == (
        0,
        0,
        False,
    )
    assert "Showing 2 of 4." in _text(runner, *command, "--limit", "2")


def test_categorize_assist_reports_every_uncategorized_transaction(
    runner: CliRunner, db: Database, tmp_path: Path
) -> None:
    _add_transactions(db, "T2", "T3")
    db.execute("INSERT INTO core.dim_accounts (account_id) VALUES ('A2')")
    _add_transactions(db, "T4", account_id="A2")

    command = ("transactions", "categorize", "assist", "--limit", "2")
    assert _summary(runner, *command) == (4, 2, True)
    assert _summary(runner, *command, "--account", "A1") == (3, 2, True)
    assert _summary(runner, *command, "--date-range", "2026-01-01,2026-01-31") == (
        0,
        0,
        False,
    )
    assert "Showing 2 of 4." in _text(runner, *command)

    exported = runner.invoke(
        app,
        [
            "transactions",
            "categorize",
            "export-uncategorized",
            "--limit",
            "2",
            "--output",
            str(tmp_path / "batch.json"),
        ],
    )
    assert exported.exit_code == 0, exported.output
    assert "2 of 4" in exported.stdout
