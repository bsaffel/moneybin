"""`transactions categorize rules` list, set and delete against a real database."""

import dataclasses
import json
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner, Result

from moneybin import error_codes
from moneybin.cli import utils as cli_utils
from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy
from moneybin.database import Database
from moneybin.services.categorization import CategorizationService
from moneybin.services.categorization._shared import CategorizationRuleInput
from tests.moneybin.test_cli._curation_helpers import make_curation_db, patch_db

runner = CliRunner()


@pytest.fixture()
def db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    database = make_curation_db(tmp_path)
    patch_db(monkeypatch, database)
    yield database
    database.close()


@pytest.fixture()
def rule_id(db: Database) -> str:
    return (
        CategorizationService(db)
        .create_rules(
            [
                CategorizationRuleInput(
                    name="Coffee", merchant_pattern="STARBUCKS", category="Food"
                )
            ],
            created_by="user",
        )
        .rule_ids[0]
    )


def _rules(*args: str, answer: str | None = None) -> Result:
    return runner.invoke(
        app, ["transactions", "categorize", "rules", *args], input=answer
    )


def _data(result: Result) -> Any:
    assert result.exit_code == 0, result.output
    return json.loads(result.stdout)["data"]


def _listed(*args: str) -> dict[str, bool]:
    rows = _data(_rules("list", *args, "--output", "json"))
    return {row["rule_id"]: row["is_active"] for row in rows}


def _ask(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let the command prompt: the test runner's streams are not a terminal."""
    policy = cli_utils.get_terminal_policy()
    interactive: TerminalPolicy = dataclasses.replace(policy, interactive=True)
    monkeypatch.setattr(
        cli_utils, "get_terminal_policy", MagicMock(return_value=interactive)
    )


def test_switch_off_list_and_switch_on(rule_id: str) -> None:
    off = _rules("set", rule_id, "--inactive")
    assert off.exit_code == 0, off.output
    assert "Rule switched off" in off.stdout
    assert "deleted" not in off.output.lower()
    assert _listed() == {}
    assert _listed("--include-inactive") == {rule_id: False}
    text = _rules("list", "--include-inactive", "--no-pager")
    assert "Inactive rules: 1" in text.stdout

    on = _rules("set", rule_id, "--active")
    assert "Rule switched on" in on.stdout
    assert _listed() == {rule_id: True}
    assert "Rule already on" in _rules("set", rule_id, "--active").stdout


def test_reapply_on_a_rule_already_off_still_names_the_undo_command(
    db: Database, rule_id: str
) -> None:
    _rules("set", rule_id, "--inactive")
    db.execute(
        """
        INSERT INTO app.transaction_categories
            (transaction_id, category_id, categorized_by, rule_id)
        SELECT 'T1', category_id, 'rule', rule_id FROM app.categorization_rules
        """
    )
    result = _rules("set", rule_id, "--inactive", "--reapply")
    assert "Rule already off" in result.stdout
    assert "categorized again" in result.stdout
    assert "moneybin system audit undo op_" in result.output

    again = _rules("set", rule_id, "--inactive", "--reapply")
    assert "audit undo" not in again.output


def test_set_requires_a_direction(rule_id: str) -> None:
    assert _rules("set", rule_id).exit_code == 2
    assert _listed() == {rule_id: True}


def test_delete_is_permanent_and_its_undo_command_restores_the_rule(
    rule_id: str,
) -> None:
    data = _data(_rules("delete", rule_id, "--yes", "--output", "json"))
    assert data["results"] == [{"rule_id": rule_id, "state": "absent", "changed": True}]
    assert _listed("--include-inactive") == {}

    undo = runner.invoke(
        app, ["system", "audit", "undo", data["operation_id"], "--yes"]
    )
    assert undo.exit_code == 0, undo.output
    assert _listed() == {rule_id: True}


def test_delete_text_names_the_undo_command(rule_id: str) -> None:
    result = _rules("delete", rule_id, "--yes")
    assert "Rule deleted" in result.stdout
    assert "deleted for good" in result.stdout
    assert "moneybin system audit undo op_" in result.output


@pytest.mark.parametrize("output_args", [[], ["--output", "json"]])
def test_delete_without_a_way_to_ask_is_refused(
    rule_id: str, output_args: list[str]
) -> None:
    result = _rules("delete", rule_id, *output_args)
    assert result.exit_code == 1
    if output_args:
        error = json.loads(result.stdout)["error"]
        assert error["code"] == error_codes.MUTATION_CONFIRMATION_REQUIRED
    assert _listed() == {rule_id: True}


@pytest.mark.parametrize(("answer", "remaining"), [("n\n", 1), ("y\n", 0)])
def test_delete_asks_first(
    rule_id: str, monkeypatch: pytest.MonkeyPatch, answer: str, remaining: int
) -> None:
    _ask(monkeypatch)
    result = _rules("delete", "Coffee", answer=answer)
    assert result.exit_code == 0, result.output
    assert f"Delete rule Coffee ({rule_id}) for good?" in result.output
    assert len(_listed()) == remaining
