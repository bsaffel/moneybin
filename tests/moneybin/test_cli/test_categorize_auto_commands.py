"""CLI argument parsing for auto-rule commands.

Business logic is tested via auto_rule_service tests.
"""

import json
import logging
import re
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.transactions.categorize import app
from moneybin.privacy.payloads.categorize import AutoStatsPayload
from moneybin.services.auto_rule_service import (
    AutoConfirmResult,
    AutoReviewResult,
)

runner = CliRunner()

# Rich's help output styles flags with ANSI escapes that can split tokens
# (e.g., `--approve-all` rendered as `--approve` + reset + `-all`), which
# breaks substring asserts. Strip ANSI before matching.
_ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def _plain(s: str) -> str:
    return _ANSI_RE.sub("", s)


def test_auto_review_help():
    """Auto review --help mentions pending proposals."""
    result = runner.invoke(app, ["auto", "review", "--help"])
    assert result.exit_code == 0
    assert "pending" in _plain(result.stdout).lower()


def test_auto_accept_help_lists_accept_and_reject_flags():
    """Auto accept --help exposes batch accept/reject flags."""
    result = runner.invoke(app, ["auto", "accept", "--help"])
    assert result.exit_code == 0
    out = _plain(result.stdout)
    assert "--accept" in out
    assert "--reject" in out
    assert "--accept-all" in out
    assert "--reject-all" in out


def test_auto_stats_help():
    """Auto stats --help renders without error."""
    result = runner.invoke(app, ["auto", "stats", "--help"])
    assert result.exit_code == 0


def test_auto_rules_help():
    """Auto rules --help renders without error."""
    result = runner.invoke(app, ["auto", "rules", "--help"])
    assert result.exit_code == 0


@pytest.mark.unit
def test_auto_subgroup_help_lists_all_actions() -> None:
    """Auto --help lists each sub-action."""
    from moneybin.cli.commands.transactions.categorize import app as categorize_app

    result = runner.invoke(categorize_app, ["auto", "--help"])
    assert result.exit_code == 0
    for action in ("review", "accept", "stats", "rules"):
        assert action in result.stdout


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_review_text_output_shows_match_count_and_flags_broad(
    mock_handle_errors: MagicMock,
    _mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Text `auto review` prints estimated_match_count and marks a broad proposal.

    Regression guard: the text loop used to print pattern/match_type/category/
    trigger_count/samples but never estimated_match_count or is_broad — only
    ``--output json`` carried them, so a human running ``auto review`` had no
    visibility into blast radius before accepting a proposal that would
    recategorize hundreds of rows.
    """
    mock_handle_errors.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.review.return_value = AutoReviewResult(
        proposals=[
            {
                "proposed_rule_id": "safe1",
                "merchant_pattern": "AMZN",
                "match_type": "contains",
                "category": "Shopping",
                "subcategory": None,
                "trigger_count": 3,
                "sample_txn_ids": [],
                "estimated_match_count": 3,
                "is_broad": False,
            },
            {
                "proposed_rule_id": "broad1",
                "merchant_pattern": "TO",
                "match_type": "exact",
                "category": "Internal Transfer",
                "subcategory": None,
                "trigger_count": 1,
                "sample_txn_ids": [],
                "estimated_match_count": 400,
                "is_broad": True,
            },
        ],
        total_count=2,
    )

    with caplog.at_level(logging.INFO):
        result = runner.invoke(app, ["auto", "review", "--no-pager"])

    assert result.exit_code == 0, result.output
    assert "safe1" in result.stdout
    assert "3" in result.stdout
    assert "broad1" in result.stdout
    assert "400" in result.stdout
    assert "require --allow-broad" in result.stdout
    assert "AMZN" not in "\n".join(record.message for record in caplog.records)


def _confirm_result(
    approved: int = 0, rejected: int = 0, skipped: int = 0
) -> AutoConfirmResult:
    return AutoConfirmResult(
        approved=approved,
        rejected=rejected,
        skipped=skipped,
        newly_categorized=0,
        rule_ids=[],
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_skips_are_partial_failures_in_text_and_json(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """A skipped proposal is preserved in the receipt but makes the batch nonzero."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.accept.return_value = _confirm_result(
        approved=1, skipped=1
    )

    text_result = runner.invoke(app, ["auto", "accept", "--accept", "a1"])
    json_result = runner.invoke(
        app, ["auto", "accept", "--accept", "a1", "--output", "json"]
    )

    assert text_result.exit_code == 1, text_result.output
    assert "partially completed" in text_result.stdout
    assert json_result.exit_code == 1, json_result.output
    body = json.loads(json_result.stdout)
    assert body["status"] == "error"
    assert body["data"]["approved"] == 1
    assert body["data"]["skipped"] == 1


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_names_each_guard_refusal_and_its_override(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """A guard refusal names the proposal, the reason, and the flag that overrides it.

    The reason used to reach the terminal only as a service WARNING log line
    that named the MCP parameter (`allow_broad`), not the CLI flag. The flag
    is named, never offered as a runnable command (categorization guide: taking
    the risk is a decision, not a rerun); the `›` line is the review.
    """
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.accept.return_value = AutoConfirmResult(
        skipped=2, refused_broad=["b1"], refused_unselective=["s1"]
    )

    text_result = runner.invoke(app, ["auto", "accept", "--accept-all"])
    json_result = runner.invoke(
        app, ["auto", "accept", "--accept-all", "--output", "json"]
    )

    assert text_result.exit_code == 1, text_result.output
    err = text_result.stderr
    assert "b1: matches far more transactions" in err
    assert "s1: its 'contains' pattern is too short" in err
    assert err.count("accepting it takes --allow-broad") == 2
    assert err.count(" Review the estimated match counts:") == 1
    assert "moneybin transactions categorize auto review" in err
    assert "auto accept --accept" not in err
    assert "b1" not in text_result.stdout
    body = json.loads(json_result.stdout)
    assert body["error"]["details"] == {
        "refused_broad": ["b1"],
        "refused_unselective": ["s1"],
    }


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_short_pattern_refusals_skip_the_review_hint_and_cap(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """`auto review` flags broad proposals only, so it is not offered for these.

    Past ten refusals the rest are counted rather than listed one per line.
    """
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    ids = [f"s{i}" for i in range(12)]
    mock_svc_cls.return_value.accept.return_value = AutoConfirmResult(
        skipped=12, refused_unselective=ids
    )

    result = runner.invoke(app, ["auto", "accept", "--accept-all"])

    assert result.exit_code == 1, result.output
    assert result.stderr.count("accepting it takes --allow-broad") == 10
    assert "2 more refused; --output json lists every id." in result.stderr
    assert "auto review" not in result.stderr


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_explicit_accept(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Explicit --accept forwards exactly the given IDs to accept()."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.accept.return_value = _confirm_result(approved=2)

    result = runner.invoke(app, ["auto", "accept", "--accept", "a1", "--accept", "a2"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=["a1", "a2"], reject=[], actor="cli", allow_broad=False
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_explicit_reject(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """Explicit --reject forwards exactly the given IDs to accept()."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.accept.return_value = _confirm_result(rejected=1)

    result = runner.invoke(app, ["auto", "accept", "--reject", "r1"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=[], reject=["r1"], actor="cli", allow_broad=False
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_accept_all_expands_pending(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--accept-all expands to every pending proposal ID."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.list_pending_proposals.return_value = [
        {"proposed_rule_id": "p1"},
        {"proposed_rule_id": "p2"},
    ]
    svc.accept.return_value = _confirm_result(approved=2)

    result = runner.invoke(app, ["auto", "accept", "--accept-all"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=["p1", "p2"], reject=[], actor="cli", allow_broad=False
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_reject_all_expands_pending(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--reject-all expands to every pending proposal ID."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.list_pending_proposals.return_value = [
        {"proposed_rule_id": "p1"},
        {"proposed_rule_id": "p2"},
    ]
    svc.accept.return_value = _confirm_result(rejected=2)

    result = runner.invoke(app, ["auto", "accept", "--reject-all"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=[], reject=["p1", "p2"], actor="cli", allow_broad=False
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_accept_all_with_explicit_reject_excludes_id(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--accept-all --reject <id> accepts all pending except <id>, which is rejected."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.list_pending_proposals.return_value = [
        {"proposed_rule_id": "p1"},
        {"proposed_rule_id": "p2"},
        {"proposed_rule_id": "p3"},
    ]
    svc.accept.return_value = _confirm_result(approved=2, rejected=1)

    result = runner.invoke(app, ["auto", "accept", "--accept-all", "--reject", "p2"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=["p1", "p3"], reject=["p2"], actor="cli", allow_broad=False
    )


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_accept_allow_broad_forwards_true(
    mock_db_ctx: MagicMock, _mock_get_db: MagicMock, mock_svc_cls: MagicMock
) -> None:
    """--allow-broad forwards allow_broad=True to accept() (F17 Layer 3 override)."""
    mock_db_ctx.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.accept.return_value = _confirm_result(approved=1)

    result = runner.invoke(app, ["auto", "accept", "--accept", "a1", "--allow-broad"])
    assert result.exit_code == 0
    svc.accept.assert_called_once_with(
        accept=["a1"], reject=[], actor="cli", allow_broad=True
    )


def test_auto_accept_help_mentions_allow_broad() -> None:
    """Auto accept --help documents --allow-broad and its blast-radius caution."""
    result = runner.invoke(app, ["auto", "accept", "--help"])
    assert result.exit_code == 0
    out = _plain(result.stdout)
    assert "--allow-broad" in out


def test_auto_accept_rejects_both_all_flags() -> None:
    """--accept-all and --reject-all are mutually exclusive (exit code 2)."""
    result = runner.invoke(app, ["auto", "accept", "--accept-all", "--reject-all"])
    assert result.exit_code == 2


# --- `--output json` goes through render_or_json ---------------------------
#
# Each of these asserts the standard envelope AND a non-empty `classes_returned`
# on the privacy audit row. The second half is what makes the first half worth
# having: `render_or_json` derives both redaction and the audit classes from the
# payload TYPE, so wrapping an untyped dict in the envelope yields a
# correct-looking shape with no redaction and an empty audit trail — worse than
# the bare `{key: payload}` it replaced, because it looks right.


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_stats_json_emits_an_envelope_and_audits_its_classes(
    mock_handle_errors: MagicMock,
    _mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`auto stats` JSON is an envelope over a typed payload, not `{"stats": …}`."""
    mock_handle_errors.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.stats.return_value = AutoStatsPayload(
        active_auto_rules=4, pending_proposals=2, transactions_categorized=17
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

    result = runner.invoke(app, ["auto", "stats", "--output", "json"])

    assert result.exit_code == 0, result.output
    body = json.loads(result.stdout)
    assert body["status"] == "ok"
    assert body["data"] == {
        "active_auto_rules": 4,
        "pending_proposals": 2,
        "transactions_categorized": 17,
    }
    assert captured["classes_returned"] == ["aggregate"]


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_rules_json_reports_the_total_in_the_envelope_summary(
    mock_handle_errors: MagicMock,
    _mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The `total` that rode beside `rules` is the envelope's own `total_count`."""
    mock_handle_errors.return_value.__enter__.return_value = MagicMock()
    svc = mock_svc_cls.return_value
    svc.list_active_rules.return_value = [
        {
            "rule_id": "r1",
            "merchant_pattern": "AMZN",
            "match_type": "contains",
            "category": "Shopping",
            "subcategory": None,
            "priority": 100,
        }
    ]
    svc.count_active_rules.return_value = 7
    captured: dict[str, object] = {}
    monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

    result = runner.invoke(app, ["auto", "rules", "--output", "json"])

    assert result.exit_code == 0, result.output
    body = json.loads(result.stdout)
    assert body["summary"]["total_count"] == 7
    assert body["summary"]["returned_count"] == 1
    assert body["data"]["rules"][0]["rule_id"] == "r1"
    # merchant_pattern is MERCHANT_NAME — the field that makes this payload
    # worth typing. An untyped dict audited nothing at all.
    assert "merchant_name" in captured["classes_returned"]  # type: ignore[operator]


@patch("moneybin.services.auto_rule_service.AutoRuleService")
@patch("moneybin.cli.commands.transactions.categorize.auto.get_database")
@patch("moneybin.cli.commands.transactions.categorize.auto.handle_cli_errors")
def test_auto_review_json_writes_the_privacy_audit_row(
    mock_handle_errors: MagicMock,
    _mock_get_db: MagicMock,
    mock_svc_cls: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`auto review` built an envelope already and emitted it without the audit row.

    Its shape assertions passed the whole time, which is why this bypass
    survived: the only observable difference was the missing privacy event.
    """
    mock_handle_errors.return_value.__enter__.return_value = MagicMock()
    mock_svc_cls.return_value.review.return_value = AutoReviewResult(
        proposals=[
            {
                "proposed_rule_id": "p1",
                "merchant_pattern": "AMZN",
                "match_type": "contains",
                "category": "Shopping",
                "subcategory": None,
                "trigger_count": 3,
                "sample_txn_ids": [],
                "estimated_match_count": 3,
                "is_broad": False,
            }
        ],
        total_count=1,
    )
    captured: dict[str, object] = {}
    monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)

    result = runner.invoke(app, ["auto", "review", "--output", "json"])

    assert result.exit_code == 0, result.output
    body = json.loads(result.stdout)
    assert body["data"]["proposals"][0]["proposed_rule_id"] == "p1"
    assert "merchant_name" in captured["classes_returned"]  # type: ignore[operator]
