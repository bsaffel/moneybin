"""CLI wiring test for `moneybin transactions categorize rules create`.

Mirrors `test_auto_accept_allow_broad_forwards_true`
(test_categorize_auto_commands.py): `--allow-broad` on `rules create` must
forward through to `CategorizationService.create_rules(allow_broad=...)` —
the specificity-gate override itself lives in the service
(test_categorization_service_writes.py::TestCreateRulesUnselectiveContainsGate);
this test only pins the CLI-to-service wiring, which had no boundary test.
"""

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin import error_codes
from moneybin.cli import utils as cli_utils
from moneybin.cli.commands.transactions.categorize import app
from moneybin.privacy.payloads.categorize import RuleConflictDetail
from moneybin.services.categorization import (
    CategorizationRuleInput,
    ConflictDecision,
    ConflictDecisionResult,
)
from moneybin.services.categorization.applier import RuleCreationResult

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


class _Stream:
    def __init__(self, tty: bool) -> None:
        self.tty = tty
        self.encoding = "utf-8"

    def isatty(self) -> bool:
        return self.tty


def _set_terminal_streams(
    monkeypatch: pytest.MonkeyPatch, *, stdin_tty: bool, stdout_tty: bool
) -> None:
    monkeypatch.setattr(
        cli_utils,
        "sys",
        SimpleNamespace(
            stdin=_Stream(stdin_tty),
            stdout=_Stream(stdout_tty),
            stderr=_Stream(True),
        ),
    )


def _rule_result() -> RuleCreationResult:
    return RuleCreationResult(
        created=1, existing=0, skipped=0, error_details=[], rule_ids=["r1"]
    )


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
    svc.categorize_pending.assert_not_called()


# --- rules resolve (MB-124) -------------------------------------------------


def _resolution(
    conflict_id: str = "conf_aaaaaaaaaaaaaaaa",
    resolution: str = "replace",
    rule_id: str | None = "r2",
) -> ConflictDecisionResult:
    return ConflictDecisionResult(
        conflict_id=conflict_id,
        resolution=resolution,  # pyright: ignore[reportArgumentType]  # test literal
        rule_id=rule_id,
        superseded_rule_ids=["r1"] if resolution == "replace" else [],
    )


@pytest.mark.parametrize("output_args", [[], ["--output", "json"]])
@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_forwards_one_replace_decision(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, output_args: list[str]
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.resolve_rule_conflicts.return_value = [_resolution()]

    result = runner.invoke(
        app,
        [
            "rules",
            "resolve",
            "conf_aaaaaaaaaaaaaaaa",
            "--replace",
            "--yes",
            *output_args,
        ],
    )

    assert result.exit_code == 0, result.output
    svc.resolve_rule_conflicts.assert_called_once_with(
        [
            ConflictDecision(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                resolution="replace",
                priority=None,
            )
        ],
        actor="cli",
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_forwards_the_reprioritize_priority(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.resolve_rule_conflicts.return_value = [_resolution(resolution="reprioritize")]

    result = runner.invoke(
        app,
        [
            "rules",
            "resolve",
            "conf_aaaaaaaaaaaaaaaa",
            "--reprioritize",
            "10",
            "--yes",
        ],
    )

    assert result.exit_code == 0, result.output
    svc.resolve_rule_conflicts.assert_called_once_with(
        [
            ConflictDecision(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                resolution="reprioritize",
                priority=10,
            )
        ],
        actor="cli",
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_reads_a_batch_file(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.resolve_rule_conflicts.return_value = [
        _resolution(),
        _resolution("conf_bbbbbbbbbbbbbbbb", "cancel", None),
    ]
    batch = tmp_path / "resolutions.json"
    batch.write_text(
        json.dumps([
            {"conflict_id": "conf_aaaaaaaaaaaaaaaa", "resolution": "replace"},
            {"conflict_id": "conf_bbbbbbbbbbbbbbbb", "resolution": "cancel"},
        ])
    )

    result = runner.invoke(
        app, ["rules", "resolve", "--from-file", str(batch), "--yes"]
    )

    assert result.exit_code == 0, result.output
    svc.resolve_rule_conflicts.assert_called_once_with(
        [
            ConflictDecision(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                resolution="replace",
                priority=None,
            ),
            ConflictDecision(
                conflict_id="conf_bbbbbbbbbbbbbbbb",
                resolution="cancel",
                priority=None,
            ),
        ],
        actor="cli",
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_refuses_two_resolutions(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app,
        ["rules", "resolve", "conf_aaaaaaaaaaaaaaaa", "--replace", "--cancel", "-y"],
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_refuses_no_resolution(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(app, ["rules", "resolve", "conf_aaaaaaaaaaaaaaaa", "-y"])

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_declined_confirmation_changes_nothing(
    mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A human who says no must not have the batch applied anyway."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    _set_terminal_streams(monkeypatch, stdin_tty=True, stdout_tty=True)

    result = runner.invoke(
        app, ["rules", "resolve", "conf_aaaaaaaaaaaaaaaa", "--replace"], input="n\n"
    )

    assert result.exit_code == 0, result.output
    assert "Rule conflict resolution cancelled" in result.stdout
    assert "No rule conflicts were changed" in result.stdout
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@pytest.mark.parametrize(
    ("output_args", "stdin_tty", "stdout_tty"),
    [([], False, True), ([], True, False), (["--output", "json"], True, True)],
)
@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_refuses_piped_confirmation_without_yes(
    mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    output_args: list[str],
    stdin_tty: bool,
    stdout_tty: bool,
) -> None:
    """A redirected ``y`` cannot apply a rule-conflict decision."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    _set_terminal_streams(monkeypatch, stdin_tty=stdin_tty, stdout_tty=stdout_tty)

    result = runner.invoke(
        app,
        [
            "rules",
            "resolve",
            "conf_aaaaaaaaaaaaaaaa",
            "--replace",
            *output_args,
        ],
        input="y\n",
    )

    assert result.exit_code == 2, result.output
    if output_args:
        body = json.loads(result.stdout)
        assert body["error"]["code"] == error_codes.MUTATION_CONFIRMATION_REQUIRED
        assert "Apply 1 rule-conflict" not in result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_missing_batch_file_exits_two(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app,
        ["rules", "resolve", "--from-file", str(tmp_path / "absent.json"), "-y"],
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_that_wrote_nothing_fails_with_a_conflict(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Nothing was written, so the call failed — and says which conflict to decide."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=0,
        error_details=[],
        rule_ids=[],
        conflicts=1,
        conflict_ids=["conf_aaaaaaaaaaaaaaaa"],
        conflict_details=[
            RuleConflictDetail(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                name="Transfer TO",
                existing_rule_id="r1",
                reason="Rule r1 already matches this pattern.",
            )
        ],
    )

    result = runner.invoke(app, [*_ARGS, "--output", "json"])

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)
    assert payload["status"] == "error"
    assert payload["error"]["code"] == error_codes.TAXONOMY_RULE_CONFLICT
    assert payload["error"]["details"] == {"conflict_ids": ["conf_aaaaaaaaaaaaaaaa"]}
    # The refusal names no rule, so the 👀 note is the only place the reader is
    # given the conflict id to resolve.
    assert "conf_aaaaaaaaaaaaaaaa" in result.stderr


_CONFLICT_ROW: dict[str, object] = {
    "conflict_id": "conf_aaaaaaaaaaaaaaaa",
    "proposed_merchant_pattern": "PRIVATEMERCHANTPATTERN",
    "proposed_match_type": "contains",
    "existing_rule_id": "r1",
    "existing_category": "Shopping",
    "existing_subcategory": None,
    "proposed_name": "Bait Shop Weekly",
    "proposed_category": "Food & Drink",
    "proposed_subcategory": None,
    "proposed_priority": 100,
}


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_list_conflicts_keeps_merchant_text_out_of_the_log(
    mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The log pipeline persists to disk and cannot mask a merchant pattern."""
    monkeypatch.setenv("COLUMNS", "240")
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.list_rule_conflicts.return_value = [_CONFLICT_ROW]

    with caplog.at_level(logging.DEBUG):
        result = runner.invoke(app, ["rules", "list-conflicts", "--wide"])

    assert result.exit_code == 0, result.output
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "PRIVATEMERCHANTPATTERN" not in logged
    assert "Bait Shop Weekly" not in logged
    # The reader still gets the row — this is a routing fix, not a redaction.
    assert "PRIVATEMERCHANTPATTERN" in result.stdout
    assert "Bait Shop Weekly" in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_partial_write_keeps_its_data_and_exits_one(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """An error envelope promises nothing changed, and one row was created.

    The exit code still says a requested rule was refused, as it does when a
    row is skipped.
    """
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=1,
        existing=0,
        skipped=0,
        error_details=[],
        rule_ids=["r2"],
        conflicts=1,
        conflict_ids=["conf_aaaaaaaaaaaaaaaa"],
        conflict_details=[
            RuleConflictDetail(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                name="Transfer TO",
                existing_rule_id="r1",
                reason="Rule r1 already matches this pattern.",
            )
        ],
    )

    result = runner.invoke(app, [*_ARGS, "--output", "json"])

    assert result.exit_code == 1, result.output
    payload = json.loads(result.stdout)
    assert payload["status"] == "ok"
    assert payload["data"]["created"] == 1
    assert payload["data"]["conflicts"] == 1


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_short_pattern_warns_with_exact_rerun_hint(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """The short-pattern refusal names no Python keyword syntax.

    It also offers a real, copyable rerun command using an exact match.
    """
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=1,
        error_details=[
            {
                "name": "Transfer TO",
                "reason": (
                    "Pattern 'TO' is too short to be a 'contains' rule — it "
                    "would match unrelated merchants (e.g. a 2-char pattern "
                    "like 'TO' matches STORE, AUTO, TOTAL). Use an exact "
                    "match for a short pattern, or allow a broad match "
                    "explicitly to accept the risk."
                ),
                "merchant_pattern": "TO",
                "category": "Transfer",
                "subcategory": "Internal Transfer",
            }
        ],
        rule_ids=[],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert "match_type=" not in result.stderr
    assert "allow_broad=True" not in result.stderr
    assert (
        "› Rerun with an exact match: moneybin transactions categorize rules "
        "create 'Transfer TO' --pattern TO --category Transfer --subcategory "
        "'Internal Transfer' --match-type exact" in result.stderr
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_conflict_hint_is_three_runnable_commands(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """No alternation: each resolution choice is its own complete command."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=1,
        existing=0,
        skipped=0,
        error_details=[],
        rule_ids=["r2"],
        conflicts=1,
        conflict_ids=["conf_aaaaaaaaaaaaaaaa"],
        conflict_details=[
            RuleConflictDetail(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                name="Transfer TO",
                existing_rule_id="r1",
                reason="Rule r1 already matches this pattern.",
            )
        ],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert "|" not in result.stderr
    resolve_cmd = "moneybin transactions categorize rules resolve conf_aaaaaaaaaaaaaaaa"
    assert f"› Decide it: {resolve_cmd} --replace" in result.stderr
    assert f"› Or: {resolve_cmd} --reprioritize <N>" in result.stderr
    assert f"› Or: {resolve_cmd} --cancel" in result.stderr


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_title_says_created_on_full_success(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = _rule_result()

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 0, result.output
    assert "Rules created" in result.stdout
    assert "partially" not in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_title_says_partially_created_on_skip(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=1,
        existing=0,
        skipped=1,
        error_details=[{"name": "x", "reason": "failed"}],
        rule_ids=["r1"],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert "Rules partially created" in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_title_says_no_rules_created_when_all_refused(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Created == 0 with no conflicts is always a refusal, never partial."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=1,
        error_details=[{"name": "x", "reason": "failed"}],
        rule_ids=[],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert "No rules created" in result.stdout
    assert "partially" not in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_title_says_already_exist_when_nothing_was_refused(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Re-running the same create is an idempotent success, not a failure."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=1,
        skipped=0,
        error_details=[],
        rule_ids=[],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 0, result.output
    assert "Rules already exist" in result.stdout
    assert "No rules created" not in result.stdout


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_exact_match_rerun_carries_the_scoping_flags(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """The suggested rerun recreates the refused rule, not a broader one."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=1,
        error_details=[
            {
                "name": "Transfer TO",
                "reason": "Pattern 'TO' is too short to be a 'contains' rule.",
                "merchant_pattern": "TO",
                "category": "Transfer",
                "subcategory": "Internal Transfer",
                # What the service echoes back from the refused row itself.
                "account": "acct1234",
                "min_amount": "5.0",
                "max_amount": "",
                "priority": "7",
            }
        ],
        rule_ids=[],
    )

    result = runner.invoke(
        app,
        [
            *_ARGS,
            "--account",
            "acct1234",
            "--min-amount",
            "5",
            "--priority",
            "7",
            "--reapply",
        ],
    )

    assert result.exit_code == 1, result.output
    assert (
        "--match-type exact --account acct1234 --min-amount 5.0 --priority 7 "
        "--reapply" in result.stderr
    )


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_from_file_rerun_keeps_each_refused_rows_own_scoping(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    """A batch row's account and amount bounds ride on its own rerun hint.

    The scoping comes from the refused row the service echoes back, not from
    the command line, so a `--from-file` batch keeps each rule's constraints
    instead of suggesting an account-agnostic recreation. The default
    priority is not echoed: `--priority 100` would only add noise.
    """
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=2,
        error_details=[
            {
                "name": "Transfer TO",
                "reason": "Pattern 'TO' is too short to be a 'contains' rule.",
                "merchant_pattern": "TO",
                "category": "Transfer",
                "subcategory": "",
                "account": "acct5678",
                "min_amount": "",
                "max_amount": "250.0",
                "priority": "5",
            },
            {
                "name": "Fee",
                "reason": "Pattern 'FE' is too short to be a 'contains' rule.",
                "merchant_pattern": "FE",
                "category": "Fees",
                "subcategory": "",
                "account_id": "",
                "min_amount": "",
                "max_amount": "",
                "priority": "100",
            },
        ],
        rule_ids=[],
    )
    batch = tmp_path / "rules.json"
    batch.write_text(
        json.dumps([
            {
                "name": "Transfer TO",
                "merchant_pattern": "TO",
                "category": "Transfer",
                "account": "acct5678",
                "max_amount": 250.0,
                "priority": 5,
            },
            {"name": "Fee", "merchant_pattern": "FE", "category": "Fees"},
        ])
    )

    result = runner.invoke(app, ["rules", "create", "--from-file", str(batch)])

    assert result.exit_code == 1, result.output
    assert (
        "--category Transfer --match-type exact --account acct5678 "
        "--max-amount 250.0 --priority 5" in result.stderr
    )
    assert "--category Fees --match-type exact" in result.stderr
    assert "--category Fees --match-type exact --" not in result.stderr
    assert "--priority 100" not in result.stderr
    assert "--reapply" not in result.stderr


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
        existing=0,
        skipped=0,
        error_details=[],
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


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_refuses_a_negative_priority(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app,
        [
            "rules",
            "resolve",
            "conf_aaaaaaaaaaaaaaaa",
            "--reprioritize=-1",
            "--yes",
        ],
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_refuses_a_priority_above_the_ceiling(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()

    result = runner.invoke(
        app,
        [
            "rules",
            "resolve",
            "conf_aaaaaaaaaaaaaaaa",
            "--reprioritize",
            "10001",
            "--yes",
        ],
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_batch_file_refuses_an_out_of_range_priority(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    batch = tmp_path / "resolutions.json"
    batch.write_text(
        json.dumps([
            {
                "conflict_id": "conf_aaaaaaaaaaaaaaaa",
                "resolution": "reprioritize",
                "priority": 999999999,
            }
        ])
    )

    result = runner.invoke(
        app, ["rules", "resolve", "--from-file", str(batch), "--yes"]
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_resolve_batch_file_refuses_a_boolean_priority(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock, tmp_path: Path
) -> None:
    """`isinstance(True, int)` is True — a bare int check lets a bool through."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    batch = tmp_path / "resolutions.json"
    batch.write_text(
        json.dumps([
            {
                "conflict_id": "conf_aaaaaaaaaaaaaaaa",
                "resolution": "reprioritize",
                "priority": True,
            }
        ])
    )

    result = runner.invoke(
        app, ["rules", "resolve", "--from-file", str(batch), "--yes"]
    )

    assert result.exit_code == 2, result.output
    mock_svc_cls.return_value.resolve_rule_conflicts.assert_not_called()


@patch("moneybin.services.categorization.CategorizationService")
@patch("moneybin.cli.commands.transactions.categorize.rules.get_database")
def test_rules_create_conflict_prints_the_same_receipt_as_a_short_pattern(
    mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Both refusals lead with the outcome and print the same counts block."""
    mock_get_db.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.create_rules.return_value = RuleCreationResult(
        created=0,
        existing=0,
        skipped=0,
        error_details=[],
        rule_ids=[],
        conflicts=1,
        conflict_ids=["conf_aaaaaaaaaaaaaaaa"],
        conflict_details=[
            RuleConflictDetail(
                conflict_id="conf_aaaaaaaaaaaaaaaa",
                name="Transfer TO",
                existing_rule_id="r1",
                reason="Rule r1 already matches this pattern.",
            )
        ],
    )

    result = runner.invoke(app, _ARGS)

    assert result.exit_code == 1, result.output
    assert [line.split() for line in result.output.splitlines()[:5]] == [
        ["×", "No", "rules", "created"],
        ["Created:", "0"],
        ["Existing:", "0"],
        ["Skipped:", "0"],
        ["Conflicts:", "1"],
    ]
    assert "Attention: Transfer TO: Rule r1 already matches" in result.stderr
