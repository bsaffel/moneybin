"""Import echoes write straight to the terminal, so file text must not steer it."""

import pytest

from moneybin.cli.commands import import_cmd
from moneybin.extractors.confidence import Confidence
from moneybin.services.import_confirmation import ConfirmationRequired, ProposedMapping


def test_echo_next_steps_withholds_a_command_holding_control_characters(
    capsys: pytest.CaptureFixture[str],
) -> None:
    import_cmd._echo_next_steps([  # pyright: ignore[reportPrivateUsage]  # the echo is the subject
        "Accept the proposed columns: `moneybin import confirm 'a\x1b[2Jb.csv'`",
        "Correct a column: `moneybin import confirm plain.csv`",
    ])

    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "Accept the proposed columns: (not shown" in out
    assert "Correct a column: `moneybin import confirm plain.csv`" in out


def test_account_proposals_cannot_steer_the_terminal_or_forge_a_line(
    capsys: pytest.CaptureFixture[str],
) -> None:
    # An OFX <ACCTID> keeps escapes and newlines; names keep bidi controls.
    # ESC c, not ESC [: click strips the latter when output is captured.
    outcome = ConfirmationRequired(
        channel="ofx",
        confidence=Confidence(score=1.0, tier="high", flagged=(), missing_required=()),
        proposed=ProposedMapping(
            field_mapping={}, sample_values={}, unmapped_columns=()
        ),
        reason="account_confirmation",
        account_proposals=[
            {
                "source_account_key": "12\x1bc34\nTo proceed: run x",
                "proposal_ref": "@0",
                "proposed_account_id": None,
                "is_new": False,
                "adopted_via": None,
                "requires_confirm": True,
                "candidates": [
                    {
                        "account_id": "abc123",
                        "account_name": "Vacation\u202e\nFund",
                        "signal": "name",
                    }
                ],
                "suggested_name": "Rainy\u202e Day",
            }
        ],
    )

    import_cmd._echo_account_proposals(outcome, err=False)  # pyright: ignore[reportPrivateUsage]  # the echo is the subject

    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "\u202e" not in out
    assert "@0  account: 1234To proceed: run x\n" in out
    assert "suggested name: Rainy Day\n" in out
    assert "candidate: abc123  (VacationFund, name)\n" in out
