"""Unit tests for the `doctor` CLI command."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.errors import RecoveryAction, UserError
from moneybin.services.doctor_service import DoctorReport, InvariantResult

runner = CliRunner()


@pytest.mark.parametrize("profile", ["sample profile", "sample " + "p" * 110])
def test_doctor_recovery_keeps_quoted_command_whole_under_ascii_quiet(
    monkeypatch: pytest.MonkeyPatch, profile: str
) -> None:
    from moneybin.cli.utils import generated_cli_command

    policy = TerminalPolicy(
        output="text",
        interactive=False,
        page=False,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=100,
        height=24,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )
    monkeypatch.setattr(
        "moneybin.cli.commands.system.doctor.get_terminal_policy", lambda: policy
    )
    action = RecoveryAction(
        tool="system_status",
        arguments={"sections": ["doctor"]},
        rationale=(
            "Run the integrity checks again after completing the recovery and "
            "review the resulting invariant status to verify."
        ),
        confidence="suggested",
        idempotent=True,
    )
    report = DoctorReport(
        invariants=[InvariantResult("test_integrity", "fail", None, [], [action])],
        transaction_count=1,
    )
    with (
        patch("moneybin.cli.commands.system.doctor.get_database"),
        patch("moneybin.cli.commands.system.doctor.DoctorService") as service,
    ):
        service.return_value.run_all.return_value = report
        result = runner.invoke(
            app, ["--profile", profile, "system", "doctor", "--quiet"]
        )
    monkeypatch.setattr("moneybin.cli.utils._flags.profile", profile)
    command = generated_cli_command("system", "doctor")

    assert result.exit_code == 1, result.output
    assert any(line.strip() == command for line in result.output.splitlines())
    assert "Suggested: Run the integrity checks" in result.output
    assert "Consider Run" not in result.output
    assert "verify.:" not in result.output
    assert "›" not in result.output


_PASSING_REPORT = DoctorReport(
    invariants=[
        InvariantResult("fct_transactions_fk_integrity", "pass", None, []),
        InvariantResult("fct_transactions_sign_convention", "pass", None, []),
        InvariantResult("bridge_transfers_balanced", "pass", None, []),
        InvariantResult("categorization_coverage", "pass", None, []),
        InvariantResult("dedup_reconciliation", "pass", None, []),
    ],
    transaction_count=100,
)

_FAILING_REPORT = DoctorReport(
    invariants=[
        InvariantResult("fct_transactions_fk_integrity", "pass", None, []),
        InvariantResult(
            "fct_transactions_sign_convention", "fail", "1 violation(s)", []
        ),
        InvariantResult("bridge_transfers_balanced", "pass", None, []),
        InvariantResult("categorization_coverage", "warn", "80% uncategorized", []),
        InvariantResult("dedup_reconciliation", "pass", None, []),
    ],
    transaction_count=50,
)


@pytest.mark.unit
def test_doctor_help_exits_cleanly() -> None:
    result = runner.invoke(app, ["system", "doctor", "--help"])
    assert result.exit_code == 0
    assert "--verbose" in result.output
    assert "--output" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_exits_0_when_all_pass(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    result = runner.invoke(app, ["system", "doctor"])
    assert result.exit_code == 0
    assert "all passing" in result.output
    mock_get_db.assert_called_once_with(read_only=True)


# --- Quiet on success (requirements 20-22) ---


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_a_fully_passing_run_prints_only_its_summary(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Requirement 20: a passing invariant is not news.

    Five ✅ lines are five lines a reader has to rule out, and the run that
    matters is the one where a ❌ sits among them. On a clean run the summary
    already says everything the roll did.
    """
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    result = runner.invoke(app, ["system", "doctor"])

    assert result.exit_code == 0
    assert "✅" not in result.output
    assert "fct_transactions_fk_integrity" not in result.output
    assert "5 invariants checked" in result.output
    # The summary is the only line this run prints — it must not open with a
    # blank line (rule 1).
    assert not result.output.startswith("\n")


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_quiet_still_reports_the_verdict_on_a_clean_run(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """The summary is doctor's result, so `-q` does not take it.

    Once requirement 20 stops narrating a passing invariant, the summary is the
    only thing a clean run prints. Gating it on `quiet` too would make
    `moneybin system doctor -q` succeed in total silence — a command whose
    whole job is to report on the ledger saying nothing about it.
    """
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    result = runner.invoke(app, ["system", "doctor", "-q"])

    assert result.exit_code == 0
    assert "5 invariants checked" in result.output
    assert "all passing" in result.output
    assert result.output.strip()


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_quiet_never_hides_a_failing_invariant(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """A flag asking for less chatter is not a claim that nothing is wrong."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT
    result = runner.invoke(app, ["system", "doctor", "-q"])

    assert result.exit_code == 1
    assert "× fct_transactions_sign_convention — 1 violation(s)" in result.output
    assert "! categorization_coverage — 80% uncategorized" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_quiet_preserves_required_recovery_actions(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Quiet preserves the failing result and the actions needed to recover."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _RECOVERY_REPORT
    result = runner.invoke(app, ["system", "doctor", "-q"])

    assert result.exit_code == 1
    assert "›" in result.output
    assert "moneybin transactions notes delete n1" in result.output
    assert "invariants checked" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_a_failing_invariant_prints_its_name_and_detail(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Requirement 22: the failure path is unchanged in content."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT
    result = runner.invoke(app, ["system", "doctor"])

    assert "× fct_transactions_sign_convention — 1 violation(s)" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_a_passing_invariant_is_hidden_beside_a_failing_one(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Requirement 20, in the case it exists for: one ❌ among four ✅."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT
    result = runner.invoke(app, ["system", "doctor"])

    assert "fct_transactions_fk_integrity" not in result.output
    assert "dedup_reconciliation" not in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_a_warning_is_never_hidden(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """A warn is not a pass, so the rule that hides a pass does not reach it.

    The summary counts warnings but does not name them, so suppressing the
    line would leave a reader knowing one exists and unable to see which. That
    is the silent masking the rest of this spec exists to prevent, arriving
    through the flag meant to reduce noise.
    """
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT
    result = runner.invoke(app, ["system", "doctor"])

    assert "categorization_coverage — 80% uncategorized" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_verbose_restores_the_full_roll(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Requirement 21: --verbose is how an operator sees what actually ran."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    result = runner.invoke(app, ["system", "doctor", "--verbose"])

    assert result.exit_code == 0
    assert result.output.count("✓") == 5
    assert "fct_transactions_fk_integrity" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_exits_1_when_any_fail(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT
    result = runner.invoke(app, ["system", "doctor"])
    assert result.exit_code == 1


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_json_output_shape(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    result = runner.invoke(app, ["system", "doctor", "--output", "json"])
    assert result.exit_code == 0
    envelope = json.loads(result.stdout)
    assert "summary" in envelope
    assert "data" in envelope
    data = envelope["data"]
    assert "passing" in data
    assert "failing" in data
    assert "warning" in data
    assert "transaction_count" in data
    assert "invariants" in data
    assert len(data["invariants"]) == 5


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_verbose_passes_flag_to_service(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    runner.invoke(app, ["system", "doctor", "--verbose"])
    mock_svc_cls.return_value.run_all.assert_called_once_with(verbose=True, full=False)


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_full_passes_flag_to_service(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _PASSING_REPORT
    runner.invoke(app, ["system", "doctor", "--full"])
    mock_svc_cls.return_value.run_all.assert_called_once_with(verbose=False, full=True)


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_warn_only_exits_0(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """warn-only status → exit 0 (not a hard failure)."""
    warn_report = DoctorReport(
        invariants=[
            InvariantResult("categorization_coverage", "warn", "80% uncategorized", []),
        ],
        transaction_count=10,
    )
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = warn_report
    result = runner.invoke(app, ["system", "doctor"])
    assert result.exit_code == 0


@patch("moneybin.cli.commands.system.doctor.unbuilt_error")
@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_a_profile_with_no_data_says_so_instead_of_listing_skips(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock, mock_unbuilt: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_unbuilt.return_value = UserError(
        "This profile has no financial data yet.",
        code="infra_setup_required",
        hint="Run 'moneybin import files <path>'",
    )
    mock_svc_cls.return_value.run_all.return_value = DoctorReport(
        invariants=[
            InvariantResult("dedup_reconciliation", "skipped", "CatalogException", [])
        ],
        transaction_count=0,
    )

    plain = runner.invoke(app, ["system", "doctor"])
    verbose = runner.invoke(app, ["system", "doctor", "--verbose"])

    assert plain.exit_code == 0, plain.output
    assert "no financial data yet" in plain.output
    assert "moneybin import files <path>" in plain.output
    assert "CatalogException" not in plain.output
    assert "dedup_reconciliation" in verbose.output


@patch(
    "moneybin.cli.commands.system.doctor.unbuilt_error", MagicMock(return_value=None)
)
@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_renders_skipped_invariant(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """A skipped invariant renders the skip icon and is counted in the summary."""
    skipped_report = DoctorReport(
        invariants=[
            InvariantResult("fct_transactions_fk_integrity", "pass", None, []),
            InvariantResult(
                "dedup_reconciliation",
                "skipped",
                "prep/core layer unavailable; import data or refresh first",
                [],
            ),
        ],
        transaction_count=0,
    )
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = skipped_report
    result = runner.invoke(app, ["system", "doctor"])
    assert result.exit_code == 0  # skipped is not a failure
    assert "!" in result.output
    assert "dedup_reconciliation" in result.output
    assert "skipped" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_json_verbose_includes_affected_ids(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    verbose_report = DoctorReport(
        invariants=[
            InvariantResult(
                "fct_transactions_fk_integrity", "fail", "1 violation(s)", ["abc123"]
            ),
        ],
        transaction_count=5,
    )
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = verbose_report
    result = runner.invoke(app, ["system", "doctor", "--output", "json", "--verbose"])
    assert result.exit_code == 1
    envelope = json.loads(result.stdout)
    inv = envelope["data"]["invariants"][0]
    assert inv["affected_ids"] == ["abc123"]


# Fixture mirrors the real orphan_app_state recipe contract: both actions use
# `transactions_annotate` (the one MCP tool the recipe emits), one `note_delete`
# request (which maps to a real `transactions notes delete` command) and one
# `tags_set` request clearing to an empty set (which has no CLI equivalent —
# see doctor.py's `_recovery_command`). notes_delete is "suggested"
# (non-idempotent across a batch — see recipe docstring), tags_set is
# "certain" (clear-to-empty is idempotent). Holding the fixture to the real
# recipe values makes this test catch future confidence-value regressions in
# the recipe itself, not just rendering.
_RECOVERY_REPORT = DoctorReport(
    invariants=[
        InvariantResult(
            "orphan_app_state",
            "fail",
            "2 orphan rows",
            ["note:n1", "tag:t2"],
            recovery_actions=[
                RecoveryAction(
                    tool="transactions_annotate",
                    arguments={"requests": [{"kind": "note_delete", "note_id": "n1"}]},
                    rationale="Delete orphan note n1.",
                    confidence="suggested",
                    idempotent=False,
                ),
                RecoveryAction(
                    tool="transactions_annotate",
                    arguments={
                        "requests": [
                            {"kind": "tags_set", "transaction_id": "t2", "tags": []}
                        ]
                    },
                    rationale="Clear orphan tags on t2.",
                    confidence="certain",
                    idempotent=True,
                ),
            ],
        ),
    ],
    transaction_count=10,
)


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_text_renders_recovery_action_hints(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """Failing invariants render a rationale and, when one exists, a runnable command.

    Neither the raw MCP tool name nor the JSON arguments leak into the text
    surface: a `[suggested]` action reads "Suggested: <rationale>", and a
    request the CLI can express (note_delete) ends the line with a copyable
    `moneybin ...` command, per requirement 7.
    """
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _RECOVERY_REPORT
    result = runner.invoke(app, ["system", "doctor"])
    assert result.exit_code == 1
    assert "transactions_annotate" not in result.output
    assert (
        "Suggested: Delete orphan note n1: moneybin transactions notes delete n1"
        in result.output
    )
    # tags_set clearing to an exact empty set has no CLI primitive — the
    # rationale alone still prints, with no command appended.
    assert "Clear orphan tags on t2." in result.output
    assert "Clear orphan tags on t2.: moneybin" not in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_text_keeps_affected_ids_in_the_unpaged_diagnostic_receipt(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """A non-verbose failure still needs the affected saved-state facts."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _RECOVERY_REPORT

    result = runner.invoke(app, ["system", "doctor"])

    assert result.exit_code == 1
    assert "Affected: note:n1, tag:t2" in result.output


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_receipt_never_starts_a_pager(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _FAILING_REPORT

    def unexpected_page(text: str, *, color: bool, wide: bool) -> bool:
        del text, color, wide
        pytest.fail("doctor is an operation receipt and must not page")

    monkeypatch.setattr("moneybin.cli.pager.page_text", unexpected_page)
    result = runner.invoke(app, ["system", "doctor"])

    assert result.exit_code == 1


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_json_includes_recovery_actions_per_invariant(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = _RECOVERY_REPORT
    result = runner.invoke(app, ["system", "doctor", "--output", "json"])
    assert result.exit_code == 1
    envelope = json.loads(result.stdout)
    inv = envelope["data"]["invariants"][0]
    assert inv["name"] == "orphan_app_state"
    tools = sorted(a["tool"] for a in inv["recovery_actions"])
    assert tools == ["transactions_annotate", "transactions_annotate"]
    # Each action ships its full executable shape — arguments are not stringified.
    # JSON output is unchanged by the text-rendering rework, so the raw tool
    # and arguments still ride the envelope for an agent to execute directly.
    notes_action = next(
        a
        for a in inv["recovery_actions"]
        if a["arguments"]["requests"][0]["kind"] == "note_delete"
    )
    assert notes_action["arguments"] == {
        "requests": [{"kind": "note_delete", "note_id": "n1"}]
    }
    assert notes_action["confidence"] == "suggested"
    assert notes_action["idempotent"] is False


@patch("moneybin.cli.commands.system.doctor.get_database")
@patch("moneybin.cli.commands.system.doctor.DoctorService")
def test_doctor_text_maps_an_accounts_set_fix_to_its_command(
    mock_svc_cls: MagicMock, mock_get_db: MagicMock
) -> None:
    """An accounts_set fix names the flag; one without a source has no command."""
    mock_get_db.return_value = MagicMock()
    mock_svc_cls.return_value.run_all.return_value = DoctorReport(
        invariants=[
            InvariantResult(
                "investment_source_overlap",
                "fail",
                "1 account has investment history from two sources",
                ["account:acc_choice"],
                recovery_actions=[
                    RecoveryAction(
                        tool="accounts_set",
                        arguments={
                            "account": "acc_choice",
                            "investment_source_type": "manual",
                        },
                        rationale="keep the recorded history",
                        confidence="suggested",
                        idempotent=True,
                    ),
                    RecoveryAction(
                        tool="accounts_set",
                        arguments={"account": "acc_choice"},
                        rationale="rename it",
                        confidence="suggested",
                        idempotent=True,
                    ),
                ],
            ),
        ],
        transaction_count=1,
    )

    result = runner.invoke(app, ["system", "doctor"])

    output = " ".join(result.output.split())  # the receipt wraps at terminal width
    assert (
        "Suggested: keep the recorded history: "
        "moneybin accounts set acc_choice --investment-source-type manual"
    ) in output
    assert "Suggested: rename it" in output
    assert "Suggested: rename it: moneybin" not in output
