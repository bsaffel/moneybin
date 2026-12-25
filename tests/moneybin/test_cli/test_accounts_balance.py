"""CLI tests for moneybin accounts balance subcommands."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.output import UNKNOWN_CURRENCY
from moneybin.privacy.payloads.balances import (
    BalanceAssertionListPayload,
    BalanceAssertionPayload,
    BalanceAssertionRow,
    BalanceObservationListPayload,
    BalanceObservationRow,
)
from moneybin.services.balance_service import BalanceService


class TestAccountsBalanceHelp:
    """Tests for `accounts balance --help` surface."""

    @pytest.mark.unit
    def test_balance_help_lists_subcommands(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["accounts", "balance", "--help"])
        assert result.exit_code == 0
        for cmd in [
            "show",
            "history",
            "assert",
            "list",
            "assertion-delete",
            "reconcile",
        ]:
            assert cmd in result.stdout


class TestAccountsBalanceMutationPresentation:
    """Human receipts for balance assertion mutations."""

    @pytest.mark.unit
    def test_assert_prints_an_unpaged_receipt(self, runner: CliRunner) -> None:
        assertion = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            notes=None,
            created_at="2026-01-31T00:00:00Z",
            currency_code="USD",
        )
        result_payload = BalanceAssertionPayload(assertion=assertion)
        mock_service = MagicMock(spec=BalanceService)
        mock_service.get_assertion_snapshot.return_value = None
        mock_service.assert_balance.return_value = result_payload
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService",
                return_value=mock_service,
            ),
        ):
            result = runner.invoke(
                app,
                ["accounts", "balance", "assert", "acct_a", "2026-01-31", "1234.56"],
            )

        assert result.exit_code == 0, result.output
        assert "Balance asserted" in result.stdout
        # Routed through `format_money` (rule 11): grouped thousands, same as
        # every other rendered amount — `1234.56` bypassed it entirely before.
        assert "1,234.56 USD" in result.stdout
        # The service rebuilds the daily balances the assertion anchors, so the
        # receipt points at no refresh.
        assert "refresh --step transform" not in result.output


class TestAccountsBalanceShow:
    """Tests for `accounts balance show`."""

    @pytest.mark.unit
    def test_show_lists_current_balances(self, runner: CliRunner) -> None:
        obs_row = BalanceObservationRow(
            account_id="acct_a",
            balance_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            is_observed=True,
            observation_source="ofx",
            reconciliation_delta=None,
            currency_code="USD",
        )
        mock_payload = BalanceObservationListPayload(observations=[obs_row])
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.current_balances.return_value = mock_payload
            result = runner.invoke(
                app, ["accounts", "balance", "show", "--output", "json"]
            )
        assert result.exit_code == 0, result.stderr
        payload = json.loads(result.stdout)
        assert payload["status"] == "ok"
        # data is the payload dict with "observations" key
        assert "observations" in payload["data"]
        assert len(payload["data"]["observations"]) == 1

    @pytest.mark.unit
    def test_show_text_prints_the_currency_beside_each_balance(
        self, runner: CliRunner
    ) -> None:
        """Text mode is the only surface where a lost currency is silent.

        Every other test here passes `--output json`, where the currency rides
        along in the payload whatever the renderer does. A bare number in text
        mode reads as the reader's own currency — the same failure shape as the
        net-worth breakdown printing a null as "None".
        """
        rows = [
            BalanceObservationRow(
                account_id="acct_a",
                balance_date=date(2026, 1, 31),
                balance=Decimal("1234.56"),
                is_observed=True,
                observation_source="ofx",
                reconciliation_delta=None,
                currency_code="EUR",
            ),
            BalanceObservationRow(
                account_id="acct_b",
                balance_date=date(2026, 1, 31),
                balance=Decimal("99.00"),
                is_observed=False,
                observation_source="ofx",
                reconciliation_delta=None,
                currency_code=None,
            ),
        ]
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.current_balances.return_value = (
                BalanceObservationListPayload(observations=rows)
            )
            result = runner.invoke(app, ["accounts", "balance", "show"])

        assert result.exit_code == 0, result.stderr
        out = result.stdout + result.stderr
        known = next(line for line in out.splitlines() if "1,234.56" in line)
        unknown = next(line for line in out.splitlines() if "99.00" in line)
        # The amount and its currency are asserted as one substring: a separate
        # `"EUR" in line` passes on a currency printed anywhere on the row,
        # including a column that is not the balance's.
        assert "1,234.56 EUR" in known
        assert f"99.00 {UNKNOWN_CURRENCY}" in unknown
        assert "True" in known
        assert "False" in unknown

    @staticmethod
    def _unanchored_payload() -> BalanceObservationListPayload:
        return BalanceObservationListPayload(
            observations=[
                BalanceObservationRow(
                    account_id="acct_b",
                    balance_date=date(2026, 1, 31),
                    balance=None,
                    is_observed=False,
                    observation_source=None,
                    reconciliation_delta=None,
                    currency_code="USD",
                ),
            ]
        )

    @pytest.mark.unit
    def test_show_text_says_no_balance_recorded(self, runner: CliRunner) -> None:
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.current_balances.return_value = (
                self._unanchored_payload()
            )
            result = runner.invoke(app, ["accounts", "balance", "show", "--wide"])

        assert result.exit_code == 0, result.stderr
        line = next(line for line in result.stdout.splitlines() if "acct_b" in line)
        assert "no balance recorded" in line
        assert "None" not in line

    @pytest.mark.unit
    def test_show_json_carries_a_null_balance(self, runner: CliRunner) -> None:
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.current_balances.return_value = (
                self._unanchored_payload()
            )
            result = runner.invoke(
                app, ["accounts", "balance", "show", "--output", "json"]
            )

        assert result.exit_code == 0, result.stderr
        (row,) = json.loads(result.stdout)["data"]["observations"]
        assert row["account_id"] == "acct_b"
        assert row["balance"] is None


class TestAccountsBalanceHistory:
    """Tests for `accounts balance history`."""

    @pytest.mark.unit
    def test_history_requires_account(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["accounts", "balance", "history"])
        assert result.exit_code == 2

    @pytest.mark.unit
    def test_history_returns_series(self, runner: CliRunner) -> None:
        obs_row = BalanceObservationRow(
            account_id="acct_a",
            balance_date=date(2026, 1, 1),
            balance=Decimal("100.00"),
            is_observed=True,
            observation_source="ofx",
            reconciliation_delta=None,
            currency_code="USD",
        )
        mock_payload = BalanceObservationListPayload(observations=[obs_row])
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.history.return_value = mock_payload
            result = runner.invoke(
                app,
                [
                    "accounts",
                    "balance",
                    "history",
                    "--account",
                    "acct_a",
                    "--output",
                    "json",
                ],
            )
        assert result.exit_code == 0, result.stderr
        mock_service_class.return_value.history.assert_called_once()


class TestAccountsBalanceAssert:
    """Tests for `accounts balance assert`."""

    @pytest.mark.unit
    def test_assert_receipt_uses_the_terminal_minus(
        self, runner: CliRunner, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An ASCII terminal gets the policy's `-`, never the Unicode minus."""
        from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols

        assertion = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("-1234.56"),
            notes=None,
            created_at="2026-01-31T00:00:00Z",
            currency_code="USD",
        )
        mock_service = MagicMock(spec=BalanceService)
        mock_service.get_assertion_snapshot.return_value = None
        mock_service.assert_balance.return_value = BalanceAssertionPayload(
            assertion=assertion
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            lambda: TerminalPolicy(
                output="text",
                interactive=False,
                page=False,
                color=False,
                style=False,
                animate_progress=False,
                stage_chatter=False,
                ascii=True,
                width=80,
                height=24,
                symbols=TerminalSymbols(
                    success="OK", attention="!", failure="X", action=">"
                ),
                minus="-",
            ),
        )
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService",
                return_value=mock_service,
            ),
        ):
            result = runner.invoke(
                app,
                # `--` ends option parsing so the negative amount is an argument.
                [
                    "accounts",
                    "balance",
                    "assert",
                    "acct_a",
                    "2026-01-31",
                    "--",
                    "-1234.56",
                ],
            )

        assert result.exit_code == 0, result.output
        assert "-1,234.56 USD" in result.stdout
        assert "\u2212" not in result.stdout

    @pytest.mark.unit
    def test_assert_writes(self, runner: CliRunner) -> None:
        # spec=BalanceService allows "assert_balance" — MagicMock rejects attribute
        # names starting with "assert" unless the mock is spec'd to a real class.
        mock_service = MagicMock(spec=BalanceService)
        assertion_row = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            notes=None,
            created_at="2026-01-31 00:00:00",
            currency_code="USD",
        )
        mock_service.assert_balance.return_value = BalanceAssertionPayload(
            assertion=assertion_row
        )
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService",
                return_value=mock_service,
            ),
        ):
            result = runner.invoke(
                app,
                [
                    "accounts",
                    "balance",
                    "assert",
                    "acct_a",
                    "2026-01-31",
                    "1234.56",
                    "--yes",
                ],
            )
        assert result.exit_code == 0, result.stderr
        mock_service.assert_balance.assert_called_once()
        call_args = mock_service.assert_balance.call_args
        assert (
            call_args.kwargs.get("account_id") == "acct_a"
            or call_args.args[0] == "acct_a"
        )

    @pytest.mark.unit
    def test_assert_with_notes(self, runner: CliRunner) -> None:
        mock_service = MagicMock(spec=BalanceService)
        assertion_row = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            notes="from paper statement",
            created_at="2026-01-31 00:00:00",
            currency_code="USD",
        )
        mock_service.assert_balance.return_value = BalanceAssertionPayload(
            assertion=assertion_row
        )
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService",
                return_value=mock_service,
            ),
        ):
            result = runner.invoke(
                app,
                [
                    "accounts",
                    "balance",
                    "assert",
                    "acct_a",
                    "2026-01-31",
                    "1234.56",
                    "--notes",
                    "from paper statement",
                    "--yes",
                ],
            )
        assert result.exit_code == 0, result.stderr


class TestAccountsBalanceList:
    """Tests for `accounts balance list`."""

    @pytest.mark.unit
    def test_list_returns_assertions(self, runner: CliRunner) -> None:
        assertion_row = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            notes=None,
            created_at="2026-01-31 12:00:00",
            currency_code="USD",
        )
        mock_payload = BalanceAssertionListPayload(assertions=[assertion_row])
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.list_assertions.return_value = mock_payload
            result = runner.invoke(
                app, ["accounts", "balance", "list", "--output", "json"]
            )
        assert result.exit_code == 0, result.stderr
        payload = json.loads(result.stdout)
        assert "data" in payload
        assert "assertions" in payload["data"]

    @pytest.mark.unit
    def test_list_text_accepts_no_pager_and_keeps_money_currency(
        self, runner: CliRunner
    ) -> None:
        row = BalanceAssertionRow(
            account_id="acct_a",
            assertion_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            notes=None,
            created_at="2026-01-31",
            currency_code="EUR",
        )
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch("moneybin.cli.commands.accounts.balance.BalanceService") as service,
        ):
            service.return_value.list_assertions.return_value = (
                BalanceAssertionListPayload(assertions=[row])
            )
            result = runner.invoke(app, ["accounts", "balance", "list", "--no-pager"])
        assert result.exit_code == 0, result.output
        assert "1,234.56 EUR" in result.output


class TestAccountsBalanceAssertionDelete:
    """Tests for `accounts balance assertion-delete`."""

    @pytest.mark.unit
    def test_assertion_delete_calls_service(self, runner: CliRunner) -> None:
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            result = runner.invoke(
                app,
                [
                    "accounts",
                    "balance",
                    "assertion-delete",
                    "acct_a",
                    "2026-01-31",
                    "--yes",
                ],
            )
        assert result.exit_code == 0, result.stderr
        assert "Balance assertion deleted" in result.stdout
        delete_mock = mock_service_class.return_value.delete_assertion
        delete_mock.assert_called_once()
        # Inspect args so a dropped account_id or actor kwarg can't slip through.
        call = delete_mock.call_args
        assert call.args[0] == "acct_a"
        assert call.kwargs["actor"] == "cli"

    @pytest.mark.unit
    def test_assertion_delete_reports_an_idempotent_noop(
        self, runner: CliRunner
    ) -> None:
        mock_service = MagicMock(spec=BalanceService)
        mock_service.delete_assertion.return_value = False
        mock_service.get_assertion_snapshot.return_value = None
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService",
                return_value=mock_service,
            ),
        ):
            result = runner.invoke(
                app,
                [
                    "accounts",
                    "balance",
                    "assertion-delete",
                    "acct_a",
                    "2026-01-31",
                    "--yes",
                ],
            )

        assert result.exit_code == 0, result.output
        assert "No balance assertion found" in result.stdout


class TestAccountsBalanceReconcile:
    """Tests for `accounts balance reconcile`."""

    @pytest.mark.unit
    def test_reconcile_returns_deltas(self, runner: CliRunner) -> None:
        obs_row = BalanceObservationRow(
            account_id="acct_a",
            balance_date=date(2026, 1, 31),
            balance=Decimal("1234.56"),
            is_observed=True,
            observation_source="ofx",
            reconciliation_delta=Decimal("5.00"),
            currency_code="USD",
        )
        mock_payload = BalanceObservationListPayload(observations=[obs_row])
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.reconcile.return_value = mock_payload
            result = runner.invoke(
                app, ["accounts", "balance", "reconcile", "--output", "json"]
            )
        assert result.exit_code == 0, result.stderr
        mock_service_class.return_value.reconcile.assert_called_once()

    @pytest.mark.unit
    def test_reconcile_threshold_passed_through(self, runner: CliRunner) -> None:
        mock_payload = BalanceObservationListPayload(observations=[])
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch(
                "moneybin.cli.commands.accounts.balance.BalanceService"
            ) as mock_service_class,
        ):
            mock_service_class.return_value.reconcile.return_value = mock_payload
            result = runner.invoke(
                app,
                ["accounts", "balance", "reconcile", "--threshold", "5.00"],
            )
        assert result.exit_code == 0, result.stderr
        call_kwargs = mock_service_class.return_value.reconcile.call_args.kwargs
        assert call_kwargs.get("threshold") == Decimal("5.00")

    @pytest.mark.unit
    def test_reconcile_text_accepts_no_pager_and_keeps_observation_status(
        self, runner: CliRunner
    ) -> None:
        row = BalanceObservationRow(
            account_id="acct_a",
            balance_date=date(2026, 1, 31),
            balance=Decimal("5.00"),
            is_observed=False,
            observation_source="ofx",
            reconciliation_delta=Decimal("1.00"),
            currency_code="EUR",
        )
        with (
            patch("moneybin.cli.commands.accounts.balance.get_database"),
            patch("moneybin.cli.commands.accounts.balance.BalanceService") as service,
        ):
            service.return_value.reconcile.return_value = BalanceObservationListPayload(
                observations=[row]
            )
            result = runner.invoke(
                app, ["accounts", "balance", "reconcile", "--no-pager"]
            )
        assert result.exit_code == 0, result.output
        assert "5.00 EUR" in result.output
        assert "False" in result.output
