"""One way to pick an account on every surface (docs/specs/account-names.md)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any, cast

import pytest
from typer._click import Command, Context
from typer.core import TyperGroup
from typer.main import get_command
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.main import app
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.services.account_service import AccountService
from tests.moneybin.db_helpers import name_account

# Names that select an existing account. `candidate_account` is the second of a pair.
SELECTORS = {"account", "accounts", "candidate_account"}
# Binding maps contain choices keyed by proposal, optionally grouped by path.
# Their values can select accounts, but the maps are not individual selectors.
NOT_SELECTORS = {
    "new_account",
    "account_name",
    "account_bindings",
    "account_bindings_by_path",
    "account_metadata",
    "account_type",
    "account_subtype",
}


def _cli_params() -> Iterator[tuple[str, Any]]:
    def walk(command: Command, path: str) -> Iterator[tuple[str, Any]]:
        if isinstance(command, TyperGroup):
            context = Context(command)
            for name in command.list_commands(context):
                child = command.get_command(context, name)
                if child is not None:
                    yield from walk(child, f"{path} {name}".strip())
        for param in command.params:
            yield path, param

    return walk(get_command(app), "")


def _schema_properties(schema: Any) -> Iterator[str]:
    if isinstance(schema, dict):
        node = cast(dict[str, Any], schema)
        yield from node.get("properties", {})
        for value in node.values():
            yield from _schema_properties(value)
    elif isinstance(schema, list):
        for value in cast(list[Any], schema):
            yield from _schema_properties(value)


def _mcp_schemas() -> dict[str, Any]:
    from moneybin.mcp.server import init_db, mcp

    init_db()
    return {t.name: t.parameters for t in asyncio.run(mcp.list_tools())}


def test_every_cli_account_selector_is_named_account() -> None:
    flags = {"--new-account", "--account-name", "--account-binding", "--account-meta"}
    wrong = [
        (path, option)
        for path, param in _cli_params()
        for option in param.opts
        if "account" in option.lower().replace("_", "-")
        and option not in {"--account", *flags}
        and option not in SELECTORS
    ]
    assert wrong == []


def test_every_mcp_account_selector_is_named_account() -> None:
    wrong = [
        (tool, name)
        for tool, schema in _mcp_schemas().items()
        for name in _schema_properties(schema)
        if "account" in name and name not in SELECTORS | NOT_SELECTORS
    ]
    assert wrong == []


_REF = "joint-checking"
_CLI: dict[str, list[str]] = {
    "accounts get": [_REF],
    "accounts set": [_REF, "--archive"],
    "accounts balance show": ["--account", _REF],
    "accounts balance history": ["--account", _REF],
    "accounts balance assert": [_REF, "2026-01-01", "1.00"],
    "accounts balance list": ["--account", _REF],
    "accounts balance assertion-delete": [_REF, "2026-01-01"],
    "accounts balance reconcile": ["--account", _REF],
    "accounts links run": [_REF, "savings"],
    "investments add": [
        *("--account", _REF, "--type", "deposit"),
        *("--date", "2026-01-01", "--amount", "1"),
    ],
    "investments list": ["--account", _REF],
    "investments holdings": ["--account", _REF],
    "investments gains": ["--account", _REF],
    "investments lots list": ["--account", _REF],
    "reports balance-drift": ["--account", _REF],
    "transactions create": ["--account", _REF, "1.00", "Coffee"],
    "transactions list": ["--account", _REF],
    "transactions categorize export-uncategorized": ["--account", _REF],
    "transactions categorize pending": ["--account", _REF],
    "transactions categorize assist": ["--account", _REF],
    "transactions categorize rules create": [
        *("Rule", "--pattern", "COFFEE", "--category", "Food & Drink"),
        *("--account", _REF),
    ],
    "import files": ["{file}", "--account", _REF],
    "import confirm": ["{file}", "--accept", "--account", _REF],
}
_MCP: dict[str, dict[str, Any]] = {
    "accounts": {"view": "detail", "account": _REF},
    "accounts_set": {"account": _REF, "is_archived": True},
    "accounts_balances": {"view": "history", "account": _REF},
    "accounts_balance_assert": {"account": _REF, "as_of": "2026-01-01", "amount": 1},
    "accounts_links_run": {"account": _REF, "candidate_account": "savings"},
    "investments": {"view": "holdings", "account": _REF},
    "investments_record": {
        "events": [
            {
                "account": _REF,
                "type": "deposit",
                "date": "2026-01-01",
                "amount": "1",
            }
        ]
    },
    "transactions": {"accounts": [_REF]},
    "transactions_create": {
        "transactions": [
            {
                "account": _REF,
                "amount": 1,
                "transaction_date": "2026-01-01",
                "description": "Coffee",
            }
        ]
    },
    "transactions_categorize_assist": {"accounts": [_REF]},
    "transactions_categorize_rules_set": {
        "rules": [
            {
                "kind": "rule",
                "state": "present",
                "matcher": {"type": "contains", "value": "COFFEE", "account": _REF},
                "category": "Food & Drink",
                "priority": 100,
            }
        ]
    },
    "reports": {"report_id": "core:balance_drift", "parameters": {"account": _REF}},
}
# These two need a staged preview and a sheet; their own tests cover the lookup.
_CLI_ELSEWHERE = {"gsheet connect"}
# Their schemas take free-form items, so the parameter does not show there.
_MCP_UNTYPED = {"reports", "investments_record", "transactions_create"}
_MCP_ELSEWHERE = {"gsheet_connect", "import_confirm"}


@pytest.fixture
def looked_up(mcp_db: Path, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """References handed to the one resolver, which then stops the operation."""
    with get_database(read_only=False) as db:
        name_account(db, "ACC001", "Joint Checking")
        name_account(db, "ACC002", "Savings")
    seen: list[str] = []
    resolve = AccountService.resolve_account

    def stop(self: AccountService, reference: str, **kwargs: Any) -> str:
        assert resolve(self, reference, **kwargs) == "ACC001"
        seen.append(reference)
        raise UserError("looked up", code=error_codes.MUTATION_INVALID_INPUT)

    monkeypatch.setattr(AccountService, "resolve_account", stop)
    return seen


def test_no_cli_command_that_takes_an_account_is_left_out() -> None:
    commands = {
        path
        for path, param in _cli_params()
        if {"--account", "account"} & set(param.opts)
    }
    assert commands == set(_CLI) | _CLI_ELSEWHERE


@pytest.mark.parametrize("command", _CLI)
def test_every_cli_command_uses_the_one_resolver(
    command: str, looked_up: list[str], tmp_path: Path
) -> None:
    file = tmp_path / "statement.csv"
    file.write_text("Date,Description,Amount\n2026-01-01,Coffee,-1.00\n")
    args = [str(file) if arg == "{file}" else arg for arg in _CLI[command]]

    result = CliRunner().invoke(app, [*command.split(), *args])

    assert looked_up == [_REF], result.output


def test_no_mcp_tool_that_takes_an_account_is_left_out() -> None:
    tools = {
        tool
        for tool, schema in _mcp_schemas().items()
        if SELECTORS & set(_schema_properties(schema))
    }
    assert tools == (set(_MCP) - _MCP_UNTYPED) | _MCP_ELSEWHERE


@pytest.mark.parametrize("tool", _MCP)
async def test_every_mcp_tool_uses_the_one_resolver(
    tool: str, looked_up: list[str]
) -> None:
    from moneybin.mcp.server import init_db, mcp

    init_db()
    result = await mcp.call_tool(tool, _MCP[tool])

    assert looked_up == [_REF], result
