"""CLI tests for moneybin accounts commands."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.extractors.account_identity import UNNAMED_ACCOUNT_LABEL
from moneybin.investments.event_curation import CurationRemap
from moneybin.investments.source_choice import SourceChoicePreview
from moneybin.privacy.payloads.accounts import (
    AccountListPayload,
    AccountResolutionItem,
    AccountResolvePayload,
    AccountSummary,
    AccountSummaryStats,
)
from moneybin.services.account_service import CLEAR


def _terminal(
    width: int, *, style: bool = False, interactive: bool = False
) -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=interactive,
        page=False,
        color=style,
        style=style,
        animate_progress=False,
        stage_chatter=True,
        ascii=True,
        width=width,
        height=24,
        symbols=TerminalSymbols(success="OK", attention="!", failure="X", action=">"),
        minus="-",
    )


def _make_account(
    account_id: str = "acct_a",
    display_name: str = "Chase Checking",
    institution_name: str = "Chase",
    account_type: str = "CHECKING",
    account_subtype: str | None = "checking",
    holder_category: str | None = "personal",
    currency_code: str = "USD",
    last_four: str | None = None,
    credit_limit: object = None,
    archived: bool = False,
    include_in_net_worth: bool = True,
) -> dict[str, object]:
    return {
        "account_id": account_id,
        "display_name": display_name,
        "institution_name": institution_name,
        "account_type": account_type,
        "account_subtype": account_subtype,
        "holder_category": holder_category,
        "currency_code": currency_code,
        "last_four": last_four,
        "credit_limit": credit_limit,
        "archived": archived,
        "include_in_net_worth": include_in_net_worth,
    }


_ACCOUNT_A = _make_account("acct_a", "Chase Checking")
_ACCOUNT_B = _make_account(
    "acct_b", "Chase Savings", account_type="SAVINGS", account_subtype="savings"
)
_ACCOUNT_ARCHIVED = _make_account(
    "acct_archived", "Old Account", institution_name="Old Bank", archived=True
)


def _empty_source_preview(source: str | None) -> SourceChoicePreview:
    return SourceChoicePreview("acct_a", source, {}, CurationRemap({}, {}), "fixture")


def test_resolve_keeps_confidence_atomic_in_a_narrow_terminal(
    monkeypatch: pytest.MonkeyPatch, runner: CliRunner
) -> None:
    """A wrapped score can read as a different confidence value."""
    import moneybin.cli.commands.accounts as accounts

    payload = AccountResolvePayload(
        matches=[
            AccountResolutionItem(
                account_id="account_identifier_that_is_intentionally_long",
                display_name="Everyday checking account with a long name",
                account_subtype="checking",
                institution_name="Example financial institution",
                confidence=0.987,
            )
        ]
    )
    database = MagicMock()
    get_database = MagicMock()
    get_database.return_value.__enter__.return_value = database
    service = MagicMock()
    service.resolve.return_value = payload
    account_service = MagicMock(return_value=service)
    monkeypatch.setattr(accounts, "get_database", get_database)
    monkeypatch.setattr(
        accounts, "get_terminal_policy", MagicMock(return_value=_terminal(24))
    )
    monkeypatch.setattr(accounts, "AccountService", account_service)

    result = runner.invoke(app, ["accounts", "resolve", "checking"])

    assert result.exit_code == 0, result.output
    assert "0.987" in result.output
    assert "0.\n987" not in result.output


def _as_account_summary(d: dict[str, object]) -> AccountSummary:
    """Build an AccountSummary from the _make_account dict shape."""
    from decimal import Decimal

    credit = d.get("credit_limit")
    return AccountSummary(
        account_id=str(d["account_id"]),
        display_name=d.get("display_name"),  # type: ignore[arg-type]
        institution_name=d.get("institution_name"),  # type: ignore[arg-type]
        account_type=str(d["account_type"]),
        account_subtype=d.get("account_subtype"),  # type: ignore[arg-type]
        holder_category=d.get("holder_category"),  # type: ignore[arg-type]
        currency_code=str(d.get("currency_code", "USD")),
        archived=bool(d.get("archived", False)),
        archived_at=d.get("archived_at"),  # type: ignore[arg-type]
        include_in_net_worth=bool(d.get("include_in_net_worth", True)),
        last_four=d.get("last_four"),  # type: ignore[arg-type]
        credit_limit=Decimal(str(credit)) if credit is not None else None,
    )


class TestAccountsHelp:
    """Tests that accounts --help surfaces the expected subcommands."""

    @pytest.mark.unit
    def test_accounts_help_lists_subcommands(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["accounts", "--help"])
        assert result.exit_code == 0
        assert "list" in result.stdout
        assert "get" in result.stdout


class TestAccountsList:
    """Tests for the accounts list command."""

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_json_returns_accounts(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[_as_account_summary(_ACCOUNT_A), _as_account_summary(_ACCOUNT_B)]
        )

        result = runner.invoke(app, ["accounts", "list", "--output", "json"])
        assert result.exit_code == 0, result.stderr
        data = json.loads(result.stdout)
        assert "data" in data
        # data is now {"rows": [...]} from AccountListPayload serialization
        assert isinstance(data["data"]["rows"], list)
        assert len(data["data"]["rows"]) == 2

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_hides_archived_by_default(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[_as_account_summary(_ACCOUNT_A)]
        )

        result = runner.invoke(app, ["accounts", "list", "--output", "json"])
        assert result.exit_code == 0
        # Verify include_archived=False was passed
        svc.list_accounts.assert_called_once_with(
            include_archived=False, type_filter=None
        )

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_include_archived_passes_flag(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[
                _as_account_summary(_ACCOUNT_A),
                _as_account_summary(_ACCOUNT_B),
                _as_account_summary(_ACCOUNT_ARCHIVED),
            ]
        )

        result = runner.invoke(
            app, ["accounts", "list", "--include-archived", "--output", "json"]
        )
        assert result.exit_code == 0
        svc.list_accounts.assert_called_once_with(
            include_archived=True, type_filter=None
        )
        ids = [a["account_id"] for a in json.loads(result.stdout)["data"]["rows"]]
        # account_id is RECORD_ID (spec D6) — passes through unmasked.
        assert "acct_archived" in ids

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_type_filter_passed_through(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[_as_account_summary(_ACCOUNT_A)]
        )

        result = runner.invoke(
            app, ["accounts", "list", "--type", "CHECKING", "--output", "json"]
        )
        assert result.exit_code == 0
        svc.list_accounts.assert_called_once_with(
            include_archived=False, type_filter="CHECKING"
        )

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_shows_the_id_of_an_account_nothing_can_name(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """The sentinel is not a selector, and `accounts set` takes only an id.

        Requirement 26 gives every row its id in a column of its own, so the
        `Unnamed account (acct_…)` suffix this row used to carry is gone: the
        id is no longer something only the nameless rows get back.
        """
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[
                _as_account_summary(
                    _make_account("acct_nameless", UNNAMED_ACCOUNT_LABEL)
                )
            ]
        )

        result = runner.invoke(app, ["accounts", "list"])

        assert result.exit_code == 0, result.stderr
        assert "acct_nameless" in result.stdout
        assert f"{UNNAMED_ACCOUNT_LABEL} (" not in result.stdout

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_shows_the_id_of_a_named_account_too(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """Requirement 26: every row carries its id, not just the nameless ones.

        A display name is not unique — two cards at one institution routinely
        share one — so a name alone cannot tell the reader which row to act on.
        This assertion was previously inverted, pinning the id's absence.
        """
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[_as_account_summary(_ACCOUNT_A)]
        )

        result = runner.invoke(app, ["accounts", "list"])

        assert result.exit_code == 0, result.stderr
        assert "Chase Checking" in result.stdout
        assert "acct_a" in result.stdout
        # Requirement 28 is about the header, not only the value: the two
        # tables join visibly because both spell the column `account_id`, and
        # every other assertion here passes just as well if this one is
        # renamed back to `id`. `transactions list` is pinned the same way by
        # `test_list_text_names_the_account_column_for_the_key_it_holds`.
        assert "account_id" in result.stdout


class TestAccountsHumanPresentation:
    """Finite account reads retain their answer through the shared renderer."""

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_get_renders_named_summary_not_raw_dataclass_fields(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """A single account remains readable when redirected or paged."""
        from moneybin.privacy.payloads.accounts import AccountDetail

        mock_get_db.return_value = MagicMock()
        mock_svc_cls.return_value.get_account.return_value = AccountDetail(
            account_id="acct_a",
            display_name="Everyday Checking",
            institution_name="Example Bank",
            official_name=None,
            account_type="depository",
            account_subtype="checking",
            holder_category="personal",
            currency_code="USD",
            credit_limit=None,
            include_in_net_worth=True,
            archived=False,
            last_four="1234",
            routing_number=None,
            archived_at=None,
            investment_source_type="manual",
            source_type="plaid",
        )

        result = runner.invoke(app, ["accounts", "get", "acct_a"])

        assert result.exit_code == 0, result.stderr
        assert "Investment source:" in result.stdout
        assert "manual" in result.stdout
        assert "Account" in result.stdout
        assert "Everyday Checking" in result.stdout
        assert "Account ID:" in result.stdout
        assert "{" not in result.stdout

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_resolve_uses_a_labeled_table(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_svc_cls.return_value.resolve.return_value = AccountResolvePayload(
            matches=[
                AccountResolutionItem(
                    account_id="acct_a",
                    display_name="Everyday Checking",
                    account_subtype="checking",
                    institution_name="Example Bank",
                    confidence=0.987,
                )
            ],
        )

        result = runner.invoke(app, ["accounts", "resolve", "checking"])

        assert result.exit_code == 0, result.stderr
        assert "account_id" in result.stdout
        assert "confidence" in result.stdout
        assert "acct_a" in result.stdout

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_distinguishes_two_accounts_sharing_a_display_name(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """Requirement 26 states the defect it closes: rows that look identical.

        Without the id column these two rows render the same three cells, and
        no amount of reading tells the user which one a later command will act
        on. This is the case the requirement exists for.
        """
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(
            rows=[
                _as_account_summary(_make_account("acct_one", "Everyday")),
                _as_account_summary(_make_account("acct_two", "Everyday")),
            ]
        )

        result = runner.invoke(app, ["accounts", "list"])

        assert result.exit_code == 0, result.stderr
        assert "acct_one" in result.stdout
        assert "acct_two" in result.stdout

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_list_prints_nothing_when_no_account_matches(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """An empty result is silence, not a header box drawn over no rows."""
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.list_accounts.return_value = AccountListPayload(rows=[])

        result = runner.invoke(app, ["accounts", "list", "--type", "loan"])

        assert result.exit_code == 0, result.stderr
        assert result.stdout.strip() == ""


class TestAccountsSummary:
    """Tests for the aggregate account summary command."""

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_summary_json_uses_shared_service_and_returns_aggregates(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_svc_cls.return_value.summary.return_value = AccountSummaryStats(
            total_accounts=3,
            count_by_type={"DEPOSITORY": 2, "CREDIT": 1},
            count_by_subtype={"checking": 1, "savings": 1, "credit card": 1},
            count_archived=1,
            count_excluded_from_net_worth=1,
            count_with_recent_activity=2,
        )

        result = runner.invoke(app, ["accounts", "summary", "--output", "json"])

        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["data"] == {
            "total_accounts": 3,
            "count_by_type": {"DEPOSITORY": 2, "CREDIT": 1},
            "count_by_subtype": {
                "checking": 1,
                "savings": 1,
                "credit card": 1,
            },
            "count_archived": 1,
            "count_excluded_from_net_worth": 1,
            "count_with_recent_activity": 2,
        }
        mock_svc_cls.return_value.summary.assert_called_once_with()


class TestAccountsGet:
    """Tests for the accounts get command."""

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_show_returns_full_record(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:

        from moneybin.privacy.payloads.accounts import AccountDetail

        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.get_account.return_value = AccountDetail(
            account_id="acct_a",
            display_name="Chase Checking",
            official_name=None,
            institution_name="Chase",
            account_type="CHECKING",
            account_subtype="checking",
            holder_category="personal",
            currency_code="USD",
            last_four=None,
            routing_number="021000021",
            credit_limit=None,
            archived=False,
            archived_at=None,
            include_in_net_worth=True,
            investment_source_type=None,
            source_type="ofx",
        )

        result = runner.invoke(app, ["accounts", "get", "acct_a", "--output", "json"])
        assert result.exit_code == 0, result.stderr
        data = json.loads(result.stdout)
        assert data["status"] == "ok"
        # account_id is RECORD_ID (spec D6) — passes through unmasked.
        assert data["data"]["account_id"] == "acct_a"
        # Local CLI JSON is unredacted; the sensitivity stamp stays.
        assert data["data"]["routing_number"] == "021000021"

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_show_unknown_exits_1(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.get_account.return_value = None

        result = runner.invoke(app, ["accounts", "get", "missing"])
        assert result.exit_code == 1
        assert (
            "missing" in result.stderr.lower() or "not found" in result.stderr.lower()
        )


class TestAccountsSetBehavioralFlags:
    """Tests for the behavioral flags folded into `accounts set`.

    Replaces the formerly-separate rename/include/archive/unarchive commands.
    Each test asserts routing through `update_account_settings` with
    the expected kwargs — service-layer behavior is verified separately in
    `tests/moneybin/test_services/test_account_service.py`.
    """

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_display_name_writes(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(display_name="Checking"),
            [],
        )
        result = runner.invoke(
            app, ["accounts", "set", "acct_a", "--display-name", "Checking"]
        )
        assert result.exit_code == 0, result.stderr
        kwargs = mock_service.call_args.kwargs
        assert kwargs["display_name"] == "Checking"

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_clear_display_name(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(display_name=None),
            [],
        )
        result = runner.invoke(
            app, ["accounts", "set", "acct_a", "--clear-display-name"]
        )
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        assert kwargs["display_name"] is CLEAR

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_include_writes_true(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(include_in_net_worth=True),
            [],
        )
        result = runner.invoke(app, ["accounts", "set", "acct_a", "--include"])
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        assert kwargs["include_in_net_worth"] is True

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_exclude_writes_false(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(include_in_net_worth=False),
            [],
        )
        result = runner.invoke(app, ["accounts", "set", "acct_a", "--exclude"])
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        assert kwargs["include_in_net_worth"] is False

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_archive_no_longer_announces_cascade(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(archived=True, include_in_net_worth=True),
            [],
        )
        result = runner.invoke(app, ["accounts", "set", "acct_a", "--archive"])
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        assert kwargs["archived"] is True
        # No cascade note anymore — archived and include_in_net_worth are independent.
        assert "net worth" not in result.stderr.lower()

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_unarchive_no_cascade_note(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(archived=False, include_in_net_worth=True),
            [],
        )
        result = runner.invoke(app, ["accounts", "set", "acct_a", "--unarchive"])
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        assert kwargs["archived"] is False
        assert "also excluded from net worth" not in result.stderr.lower()

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.update_account_settings")
    def test_set_archive_and_unarchive_mutex(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """Passing both --archive and --unarchive collapses to whichever Typer parses last.

        Typer's flag-pair `--archive/--unarchive` is a single boolean — later
        flag wins. Documenting the behavior so a future change can lock in
        an explicit mutex error if desired.
        """
        mock_get_db.return_value = MagicMock()
        mock_service = mock_svc_cls
        mock_service.return_value = (
            MagicMock(archived=False, include_in_net_worth=False),
            [],
        )
        result = runner.invoke(
            app, ["accounts", "set", "acct_a", "--archive", "--unarchive"]
        )
        assert result.exit_code == 0
        kwargs = mock_service.call_args.kwargs
        # --unarchive came last → archived=False wins
        assert kwargs["archived"] is False


class TestAccountsSet:
    """Tests for the accounts set command."""

    @pytest.mark.unit
    def test_set_requires_at_least_one_flag(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["accounts", "set", "acct_a"])
        assert result.exit_code == 2
        # Usage error should mention that a flag is needed
        assert "flag" in result.stderr.lower() or "required" in result.stderr.lower()

    @pytest.mark.unit
    def test_set_currency_points_at_no_rebuild(self, runner: CliRunner) -> None:
        """The service rebuilds what a currency change feeds before it returns."""
        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(currency_code="EUR"),
                [],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--currency", "EUR"]
            )

        assert result.exit_code == 0, result.output
        assert "refresh --step transform" not in result.output

    @pytest.mark.unit
    def test_set_display_name_alone_has_no_rebuild_warning(
        self, runner: CliRunner
    ) -> None:
        """A field the report pipeline never reads gets no rebuild disclosure."""
        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(display_name="Checking"),
                [],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--display-name", "Checking"]
            )

        assert result.exit_code == 0, result.output
        assert "refresh --step transform" not in result.output

    @pytest.mark.unit
    def test_set_writes_canonical_subtype(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(account_subtype="checking"),
                [],  # no warnings — canonical value
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--subtype", "checking", "--yes"]
            )
        assert result.exit_code == 0, result.stderr
        # Verify the mutation workflow was called with the canonical subtype
        call_kwargs = mock_service.call_args.kwargs
        assert call_kwargs.get("account_subtype") == "checking"

    @pytest.mark.unit
    def test_set_clear_credit_limit(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        from moneybin.services.account_service import CLEAR

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(credit_limit=None),
                [],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--clear-credit-limit", "--yes"]
            )
        assert result.exit_code == 0, result.stderr
        call_kwargs = mock_service.call_args.kwargs
        assert call_kwargs.get("credit_limit") is CLEAR

    @pytest.mark.unit
    def test_set_investment_source_type_passes_the_value_and_confirms(
        self, runner: CliRunner
    ) -> None:
        preview = _empty_source_preview("manual")
        with (
            patch(
                "moneybin.services.investment_membership_service.InvestmentMembershipService"
            ) as mock_membership,
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings",
                return_value=(MagicMock(), []),
            ) as mock_update,
            patch(
                "moneybin.cli.commands.accounts.AccountService"
            ) as mock_service_class,
        ):
            mock_membership.return_value.preview_source_choice.return_value = preview
            mock_service = mock_service_class.return_value
            mock_service.investment_source_confirmation.return_value = (
                "Using 2 recorded trades; ignoring 3 synced trades (kept, not deleted)"
            )
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--investment-source-type", "manual"],
            )

        assert result.exit_code == 0, result.output
        kwargs = mock_update.call_args.kwargs
        assert kwargs["investment_source_type"] == "manual"
        assert kwargs["verify_source_choice"] == preview.verify
        mock_membership.return_value.preview_source_choice.assert_called_once_with(
            "acct_a", "manual"
        )
        assert "Using 2 recorded trades; ignoring 3 synced trades" in result.output

    @pytest.mark.unit
    def test_set_choice_before_any_rows_prints_the_choice_not_every_source(
        self, runner: CliRunner
    ) -> None:
        preview = _empty_source_preview("plaid")
        with (
            patch(
                "moneybin.services.investment_membership_service.InvestmentMembershipService"
            ) as mock_membership,
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings",
                return_value=(MagicMock(), []),
            ) as mock_update,
            patch(
                "moneybin.cli.commands.accounts.AccountService"
            ) as mock_service_class,
        ):
            mock_membership.return_value.preview_source_choice.return_value = preview
            mock_service = mock_service_class.return_value
            mock_service.investment_source_confirmation.return_value = (
                "Using synced trades (none yet)"
            )
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--investment-source-type", "plaid"],
            )

        assert result.exit_code == 0, result.output
        mock_update.assert_called_once()
        assert "Using synced trades (none yet)" in result.output
        assert "every source" not in result.output
        assert mock_update.call_args.kwargs["verify_source_choice"] == preview.verify
        mock_membership.return_value.preview_source_choice.assert_called_once_with(
            "acct_a", "plaid"
        )

    @pytest.mark.unit
    def test_set_clear_investment_source_type_passes_clear(
        self, runner: CliRunner
    ) -> None:
        preview = _empty_source_preview(None)
        with (
            patch(
                "moneybin.services.investment_membership_service.InvestmentMembershipService"
            ) as mock_membership,
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings",
                return_value=(MagicMock(), []),
            ) as mock_update,
            patch(
                "moneybin.cli.commands.accounts.AccountService"
            ) as mock_service_class,
        ):
            mock_membership.return_value.preview_source_choice.return_value = preview
            mock_service = mock_service_class.return_value
            mock_service.investment_source_confirmation.return_value = None
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--clear-investment-source-type"],
            )

        assert result.exit_code == 0, result.output
        kwargs = mock_update.call_args.kwargs
        assert kwargs["investment_source_type"] is CLEAR
        assert kwargs["verify_source_choice"] == preview.verify
        mock_membership.return_value.preview_source_choice.assert_called_once_with(
            "acct_a", None
        )
        assert "every source" in result.output

    @pytest.mark.unit
    def test_set_other_fields_do_not_ask_for_a_confirmation(
        self, runner: CliRunner
    ) -> None:
        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings",
                return_value=(MagicMock(), []),
            ) as mock_update,
            patch(
                "moneybin.cli.commands.accounts.AccountService"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class.return_value
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--display-name", "Checking"]
            )

        assert result.exit_code == 0, result.output
        mock_update.assert_called_once()
        mock_service.investment_source_confirmation.assert_not_called()

    @pytest.mark.unit
    def test_set_unknown_subtype_non_tty_no_yes_exits_2(
        self, runner: CliRunner
    ) -> None:
        from unittest.mock import patch

        # CliRunner is non-TTY by default. Without --yes, non-canonical subtype
        # should exit 2 with a warning and NOT call the service.
        with patch(
            "moneybin.cli.commands.accounts.update_account_settings"
        ) as mock_service_class:
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--subtype", "chequing"]
            )
        assert result.exit_code == 2
        assert "chequing" in result.stderr.lower()
        # Service must NOT have been called
        mock_service_class.assert_not_called()

    @pytest.mark.unit
    def test_set_padded_canonical_subtype_writes_without_refusing(
        self, runner: CliRunner
    ) -> None:
        """The prompt has to judge the value the service will store.

        Non-TTY without `--yes` refuses anything non-canonical outright, so
        checking the untrimmed flag turns one stray space into a hard refusal
        of a subtype MoneyBin recognizes.
        """
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(account_subtype="checking"),
                [],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--subtype", "  checking  "]
            )
        assert result.exit_code == 0, result.stderr
        kwargs = mock_service.call_args.kwargs
        assert kwargs["account_subtype"] == "checking"

    @pytest.mark.unit
    def test_set_unknown_subtype_with_yes_writes(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(account_subtype="chequing"),
                [
                    {
                        "field": "account_subtype",
                        "message": "...",
                        "suggestion": "checking",
                    }
                ],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--subtype", "chequing", "--yes"]
            )
        assert result.exit_code == 0
        mock_service.assert_called_once()

    @pytest.mark.unit
    def test_set_default_cost_basis_method_persists(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(default_cost_basis_method="fifo"),
                [],
            )
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--default-cost-basis-method", "fifo"],
            )
        assert result.exit_code == 0, result.stderr
        call_kwargs = mock_service.call_args.kwargs
        assert call_kwargs.get("default_cost_basis_method") == "fifo"

    @pytest.mark.unit
    def test_set_clear_default_cost_basis_method(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        from moneybin.services.account_service import CLEAR

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(default_cost_basis_method=None),
                [],
            )
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--clear-default-cost-basis-method"],
            )
        assert result.exit_code == 0, result.stderr
        call_kwargs = mock_service.call_args.kwargs
        assert call_kwargs.get("default_cost_basis_method") is CLEAR

    @pytest.mark.unit
    def test_set_unknown_holder_category_non_tty_exits_2(
        self, runner: CliRunner
    ) -> None:
        from unittest.mock import patch

        with patch(
            "moneybin.cli.commands.accounts.update_account_settings"
        ) as mock_service_class:
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--holder-category", "corporate"]
            )
        assert result.exit_code == 2
        assert "corporate" in result.stderr.lower()
        mock_service_class.assert_not_called()

    @pytest.mark.unit
    def test_set_credit_limit_parses_decimal(self, runner: CliRunner) -> None:
        from decimal import Decimal
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(credit_limit=Decimal("5000.00")),
                [],
            )
            result = runner.invoke(
                app, ["accounts", "set", "acct_a", "--credit-limit", "5000.00", "--yes"]
            )
        assert result.exit_code == 0, result.stderr
        call_kwargs = mock_service.call_args.kwargs
        assert call_kwargs.get("credit_limit") == Decimal("5000.00")

    @pytest.mark.unit
    def test_set_canonical_holder_category_no_prompt(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        with (
            patch("moneybin.cli.commands.accounts.get_database"),
            patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class,
        ):
            mock_service = mock_service_class
            mock_service.return_value = (
                MagicMock(holder_category="business"),
                [],
            )
            # No --yes needed; canonical value doesn't trigger the prompt
            result = runner.invoke(
                app,
                ["accounts", "set", "acct_a", "--holder-category", "business"],
            )
        assert result.exit_code == 0, result.stderr
        mock_service.assert_called_once()

    @pytest.mark.unit
    def test_set_unknown_subtype_tty_confirm_yes(self, runner: CliRunner) -> None:
        from unittest.mock import MagicMock, patch

        with patch(
            "moneybin.cli.commands.accounts.get_terminal_policy",
            return_value=_terminal(80, interactive=True),
        ):
            with (
                patch("moneybin.cli.commands.accounts.get_database"),
                patch(
                    "moneybin.cli.commands.accounts.update_account_settings"
                ) as mock_service_class,
            ):
                mock_service = mock_service_class
                mock_service.return_value = (
                    MagicMock(account_subtype="chequing"),
                    [
                        {
                            "field": "account_subtype",
                            "message": "...",
                            "suggestion": "checking",
                        }
                    ],
                )
                result = runner.invoke(
                    app,
                    ["accounts", "set", "acct_a", "--subtype", "chequing"],
                    input="y\n",
                )
        assert result.exit_code == 0, result.stderr
        mock_service.assert_called_once()
        assert "chequing" in result.stderr.lower()

    @pytest.mark.unit
    def test_set_unknown_subtype_tty_confirm_no(self, runner: CliRunner) -> None:
        from unittest.mock import patch

        with patch(
            "moneybin.cli.commands.accounts.get_terminal_policy",
            return_value=_terminal(80, interactive=True),
        ):
            with patch(
                "moneybin.cli.commands.accounts.update_account_settings"
            ) as mock_service_class:
                result = runner.invoke(
                    app,
                    ["accounts", "set", "acct_a", "--subtype", "chequing"],
                    input="n\n",
                )
        assert result.exit_code == 2
        mock_service_class.assert_not_called()

    @pytest.mark.unit
    def test_set_unknown_subtype_refuses_when_stdout_is_redirected(self) -> None:
        """A readable piped answer cannot authorize a non-canonical write."""
        from unittest.mock import MagicMock, patch

        from moneybin.cli.commands.accounts import (
            _maybe_prompt_soft_validation,  # pyright: ignore[reportPrivateUsage]
        )

        with (
            patch(
                "moneybin.cli.commands.accounts.get_terminal_policy",
                return_value=MagicMock(interactive=False),
            ),
            patch(
                "moneybin.cli.commands.accounts.typer.confirm", return_value=True
            ) as confirm,
        ):
            approved = _maybe_prompt_soft_validation(
                "Plaid subtype",
                "chequing",
                is_canonical=False,
                suggestion="checking",
                yes=False,
            )

        assert not approved
        confirm.assert_not_called()


class TestAccountsResolve:
    """Tests for the `moneybin accounts resolve` CLI command."""

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_text_output_prints_match(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """Text mode prints account_id and display_name for each match."""
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.resolve.return_value = AccountResolvePayload(
            matches=[
                AccountResolutionItem(
                    account_id="a1",
                    display_name="Chase Checking",
                    account_subtype="checking",
                    institution_name="Chase",
                    confidence=1.0,
                )
            ]
        )
        result = runner.invoke(app, ["accounts", "resolve", "chase"])
        assert result.exit_code == 0, result.stderr
        assert "a1" in result.stdout
        assert "Chase Checking" in result.stdout

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_json_output_returns_envelope(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """`--output json` returns the same envelope shape MCP returns."""
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.resolve.return_value = AccountResolvePayload(
            matches=[
                AccountResolutionItem(
                    account_id="a1",
                    display_name="Chase Checking",
                    account_subtype="checking",
                    institution_name="Chase",
                    confidence=1.0,
                )
            ]
        )
        result = runner.invoke(
            app, ["accounts", "resolve", "chase", "--output", "json"]
        )
        assert result.exit_code == 0, result.stderr
        payload = json.loads(result.stdout)
        # AccountResolvePayload's highest class is USER_NOTE (display_name) → MEDIUM;
        # account_id is RECORD_ID (spec D6). render_or_json stamps the derived tier.
        assert payload["summary"]["sensitivity"] == "medium"
        # data is {"matches": [...]} from AccountResolvePayload serialization
        # account_id is RECORD_ID (spec D6) — passes through unmasked.
        assert payload["data"]["matches"][0]["account_id"] == "a1"
        assert payload["data"]["matches"][0]["confidence"] == 1.0

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_limit_flag_passed_to_service(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """--limit caps the number of results requested from the service."""
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.resolve.return_value = AccountResolvePayload(matches=[])
        result = runner.invoke(app, ["accounts", "resolve", "account", "--limit", "1"])
        assert result.exit_code == 0
        svc.resolve.assert_called_once_with(query="account", limit=1)

    @pytest.mark.unit
    @patch("moneybin.cli.commands.accounts.get_database")
    @patch("moneybin.cli.commands.accounts.AccountService")
    def test_no_matches_text_mode_remains_visible_under_quiet_without_pager(
        self,
        mock_svc_cls: MagicMock,
        mock_get_db: MagicMock,
        runner: CliRunner,
    ) -> None:
        """A finite empty answer retains its scope and safe next step."""
        mock_get_db.return_value = MagicMock()
        svc = mock_svc_cls.return_value
        svc.resolve.return_value = AccountResolvePayload(matches=[])
        result = runner.invoke(
            app, ["accounts", "resolve", "zzz", "--quiet", "--no-pager"]
        )
        assert result.exit_code == 0
        assert "No accounts match 'zzz'." in result.stdout
        assert "Try: moneybin accounts list" in result.stdout
        assert result.stderr == ""


@pytest.mark.unit
def test_type_override_normalizes_and_clears_through_cli(
    db: object, runner: CliRunner, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import nullcontext

    from moneybin.database import Database
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.account_service import AccountService
    from moneybin.services.refresh_outcome import StageOutcome
    from tests.moneybin.db_helpers import create_core_tables

    assert isinstance(db, Database)
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, source_type) "
        "VALUES ('task8_cli', 'ofx')"
    )

    def database_context(*, read_only: bool) -> nullcontext[Database]:
        assert read_only is False
        return nullcontext(db)

    monkeypatch.setattr("moneybin.cli.commands.accounts.get_database", database_context)
    monkeypatch.setattr("moneybin.services.restate.restate_after_write", MagicMock())
    refresh = MagicMock(
        return_value=RefreshResult(
            applied=True,
            duration_seconds=0.1,
            stages=tuple(
                StageOutcome(step=step, ran=True)
                for step in ("match", "investment_match", "transform", "categorize")
            ),
        )
    )
    monkeypatch.setattr("moneybin.orchestration.account_mutations.refresh", refresh)
    result = runner.invoke(app, ["accounts", "set", "task8_cli", "--type", " CREDIT "])
    assert result.exit_code == 0, result.output
    refresh.assert_called_once_with(
        db, steps=["match", "transform", "categorize"], actor="cli"
    )
    refresh.reset_mock()
    settings = AccountService(db)._load_settings("task8_cli")  # pyright: ignore[reportPrivateUsage]
    assert settings is not None and settings.to_dict()["account_type"] == "credit"
    cleared = runner.invoke(
        app, ["accounts", "set", "task8_cli", "--type", "loan", "--clear-type"]
    )
    assert cleared.exit_code == 0, cleared.output
    refresh.assert_called_once_with(
        db, steps=["match", "transform", "categorize"], actor="cli"
    )
    settings = AccountService(db)._load_settings("task8_cli")  # pyright: ignore[reportPrivateUsage]
    assert settings is not None and settings.to_dict()["account_type"] is None
    invalid = runner.invoke(app, ["accounts", "set", "task8_cli", "--type", "checking"])
    assert invalid.exit_code != 0
    assert "Invalid account type" in invalid.output
