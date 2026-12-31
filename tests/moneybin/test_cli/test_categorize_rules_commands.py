"""CLI wiring test for `moneybin transactions categorize rules create`.

Mirrors `test_auto_accept_allow_broad_forwards_true`
(test_categorize_auto_commands.py): `--allow-broad` on `rules create` must
forward through to `CategorizationService.create_rules(allow_broad=...)` —
the specificity-gate override itself lives in the service
(test_categorization_service_writes.py::TestCreateRulesUnselectiveContainsGate);
this test only pins the CLI-to-service wiring, which had no boundary test.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli.commands.transactions.categorize import app
from moneybin.services.categorization import (
    CategorizationRuleInput,
)
from moneybin.services.categorization.applier import RuleCreationResult
from moneybin.services.categorization.conflicts import RuleConflict

runner = CliRunner()

_EXPECTED_ITEM = CategorizationRuleInput(
    name="Transfer TO",
    merchant_pattern="TO",
    category="Transfer",
    subcategory="Internal Transfer",
    match_type="contains",
)

_ARGS = [
    "rules",
    "create",
    "Transfer TO",
    "--pattern",
    "TO",
    "--category",
    "Transfer",
    "--subcategory",
    "Internal Transfer",
    "--match-type",
    "contains",
]


def _rule_result() -> RuleCreationResult:
    return RuleCreationResult(created=1, rule_ids=["r1"])


_CONFLICT = RuleConflict(
    conflict_id="conf_aaaaaaaaaaaaaaaa",
    matcher_digest="a" * 64,
    existing_rule_id="r1",
    existing_name="Older",
    existing_category="Shopping",
    existing_subcategory=None,
    existing_priority=100,
    existing_rule_updated_at=datetime(2026, 1, 1, tzinfo=UTC),
    proposed_name="Transfer TO",
    proposed_merchant_pattern="TO",
    proposed_match_type="contains",
    proposed_min_amount=None,
    proposed_max_amount=None,
    proposed_account_id=None,
    proposed_category="Transfer",
    proposed_subcategory="Internal Transfer",
    proposed_priority=100,
    proposed_created_by="user",
)
_TOO_SHORT = {"name": "Transfer TO", "reason": "This pattern is too short."}


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_allow_broad_forwards_true(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--allow-broad forwards allow_broad=True to create_rules()."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = _rule_result()

    result = runner.invoke(app, [*_ARGS, "--allow-broad"])

    assert result.exit_code == 0, result.output
    svc.create_rules.assert_called_once_with(
        [_EXPECTED_ITEM],
        reapply=False,
        created_by="user",
        actor="cli",
        allow_broad=True,
        problems=[],
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_allow_broad_defaults_to_false(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Without the flag, create_rules() is called with allow_broad=False."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = _rule_result()

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 0, result.output
    svc.create_rules.assert_called_once_with(
        [_EXPECTED_ITEM],
        reapply=False,
        created_by="user",
        actor="cli",
        allow_broad=False,
        problems=[],
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_apply_runs_only_the_rules_engine(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """The rules subcommand must not apply merchants or provider-native data."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.categorize_run.return_value = {
        "applied_by_method": {"rules": 2},
        "total_applied": 2,
    }

    result = runner.invoke(app, ["rules", "apply"])

    assert result.exit_code == 0, result.output
    svc.categorize_run.assert_called_once_with(methods=["rules"])
    svc.orchestrator.categorize_pending.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_apply_json_counts_what_it_categorized(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.categorize_run.return_value = {
        "applied_by_method": {"rules": 2},
        "total_applied": 2,
    }

    result = runner.invoke(app, ["rules", "apply", "--output", "json"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["data"] == {
        "applied_by_method": {"rules": 2},
        "total_applied": 2,
        "kind": "categorize",
    }


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_json_refusal_is_one_error(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Nothing was saved, so the call failed and lists every problem."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        problems=[_TOO_SHORT], conflicts=[_CONFLICT]
    )

    result = runner.invoke(app, [*_ARGS, "--output", "json"])

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)
    assert payload["status"] == "error"
    assert payload["error"]["code"] == error_codes.MUTATION_INVALID_INPUT
    assert payload["error"]["details"] == {
        "problems": [_TOO_SHORT],
        "conflict_ids": ["conf_aaaaaaaaaaaaaaaa"],
    }


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_json_conflict_keeps_its_own_code(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(conflicts=[_CONFLICT])

    result = runner.invoke(app, [*_ARGS, "--output", "json"])

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)
    assert payload["error"]["code"] == error_codes.TAXONOMY_RULE_CONFLICT
    assert payload["error"]["details"] == {"conflict_ids": ["conf_aaaaaaaaaaaaaaaa"]}
    # The refusal names no rule, so the note does.
    assert "Transfer TO" in result.stderr


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_short_pattern_offers_an_exact_match(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """The rerun recreates the refused rule with its own scoping, not a broader one."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(problems=[_TOO_SHORT])

    result = runner.invoke(
        app,
        [
            *_ARGS,
            "--account",
            "checking",
            "--min-amount",
            "5",
            "--priority",
            "7",
            "--reapply",
        ],
    )

    assert result.exit_code == 1, result.output
    assert (
        "› Rerun with an exact match: moneybin transactions categorize rules "
        "create 'Transfer TO' --pattern TO --category Transfer --subcategory "
        "'Internal Transfer' --match-type exact --account checking "
        "--min-amount 5 --priority 7 --reapply" in result.stderr
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_conflict_hint_is_three_runnable_commands(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """No alternation: each resolution choice is its own complete command."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(conflicts=[_CONFLICT])

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert "|" not in result.stderr
    decide = "moneybin review decide --type rule-conflicts conf_aaaaaaaaaaaaaaaa"
    assert f"› Decide it: {decide} replace" in result.stderr
    assert f"› Or: {decide} reprioritize --priority <N>" in result.stderr
    assert f"› Or: {decide} cancel" in result.stderr


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_refused_file_counts_and_names_every_problem(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    """A file is fixed and rerun whole, so no single-rule rerun is offered."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        problems=[_TOO_SHORT, {"name": "Fee", "reason": "category: Field required"}]
    )

    batch = tmp_path / "rules.json"
    batch.write_text(
        json.dumps([
            {"name": "Transfer TO", "merchant_pattern": "TO", "category": "Transfer"},
            {"name": "Fee", "merchant_pattern": "FEE CHARGE"},
            {"name": "Fine", "merchant_pattern": "AMAZON", "category": "Shopping"},
        ])
    )

    result = runner.invoke(app, ["rules", "create", "--from-file", str(batch)])

    assert result.exit_code == 1, result.output
    # The row without a category reaches the service as a problem.
    [parse_problem] = svc.create_rules.call_args.kwargs["problems"]
    assert parse_problem["name"] == "Fee"
    assert [line.split() for line in result.stdout.splitlines()[:3]] == [
        ["×", "No", "rules", "saved"],
        ["Submitted:", "3"],
        ["Refused:", "2"],
    ]
    assert "Attention: Transfer TO: This pattern is too short." in result.stderr
    assert "Attention: Fee: category: Field required" in result.stderr
    assert "Rerun with an exact match" not in result.stderr


@pytest.mark.parametrize(
    ("outcome", "title"),
    [
        (RuleCreationResult(created=1, updated=1), "Rules created"),
        (RuleCreationResult(updated=1), "Rules updated"),
        (RuleCreationResult(existing=1), "Rules already exist"),
    ],
)
@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_title_names_what_changed(
    mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    outcome: RuleCreationResult,
    title: str,
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = outcome

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 0, result.output
    assert title in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_shows_recategorized_count_after_reapply(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--reapply's post-commit sweep total is on the receipt, not hidden."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=1,
        rule_ids=["r1"],
        recategorized=42,
    )

    result = runner.invoke(app, [*_ARGS, "--reapply"])

    assert result.exit_code == 0, result.output
    assert "Recategorized: 42 rows (every active rule, not just this one)" in (
        result.stdout
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_omits_recategorized_row_without_reapply(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = _rule_result()  # recategorized defaults to None

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 0, result.output
    assert "Recategorized" not in result.stdout
