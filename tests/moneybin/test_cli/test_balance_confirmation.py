"""Selective confirmation protects existing assertions without gating new data."""

import json
from collections.abc import Generator, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import date
from decimal import Decimal
from unittest.mock import patch

import pytest
from typer.testing import CliRunner, Result

from moneybin import error_codes
from moneybin.cli.main import app
from moneybin.cli.utils import get_terminal_policy
from moneybin.database import Database
from moneybin.services.balance_service import BalanceService
from tests.moneybin.db_helpers import (
    create_core_tables,
    install_prep_view,
    link_dim_accounts,
    name_account,
)

BalanceCLI = tuple[BalanceService, list[dict[str, bool]]]


@pytest.fixture()
def balance_cli(db: Database) -> Iterator[BalanceCLI]:
    create_core_tables(db)
    db.execute("""INSERT INTO core.dim_accounts
        (account_id, account_type, institution_name, source_type, currency_code)
        VALUES ('acct_a', 'CHECKING', 'Test Bank', 'ofx', 'USD')""")
    link_dim_accounts(db)
    name_account(db, "acct_a", "Joint Checking")
    db.execute("UPDATE core.dim_accounts SET account_name = 'Joint Checking'")
    active: list[dict[str, bool]] = []

    @contextmanager
    def database(**kwargs: bool) -> Generator[Database, None, None]:
        active.append(kwargs)
        try:
            yield db
        finally:
            active.pop()

    with patch("moneybin.cli.commands.accounts.balance.get_database", database):
        yield BalanceService(db), active


def invoke(runner: CliRunner, *args: str) -> Result:
    return runner.invoke(app, ["accounts", "balance", *args])


@pytest.mark.unit
@pytest.mark.parametrize("ascii_only,minus", [(True, "-"), (False, "−")])
@pytest.mark.parametrize("operation", ["assert", "assertion-delete"])
def test_confirmation_formats_balances_with_terminal_money_policy(
    runner: CliRunner,
    balance_cli: BalanceCLI,
    ascii_only: bool,
    minus: str,
    operation: str,
) -> None:
    service, _ = balance_cli
    service.assert_balance(
        "acct_a", date(2026, 1, 31), Decimal("-1234.56"), actor="cli"
    )
    policy = replace(
        get_terminal_policy(), interactive=True, ascii=ascii_only, minus=minus
    )
    args = [operation, "acct_a", "2026-01-31"]
    if operation == "assert":
        args.extend(["--", "-2345.67"])
    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=policy,
        ),
        patch("typer.confirm", return_value=False),
    ):
        result = invoke(runner, *args)
    assert result.exit_code == 0, result.output
    before = next(
        line for line in result.output.splitlines() if "Before balance" in line
    )
    after = next(line for line in result.output.splitlines() if "After balance" in line)
    assert f"{minus}1,234.56 USD" in before
    if operation == "assert":
        assert f"{minus}2,345.67 USD" in after
    else:
        assert after.split(":", 1)[1].strip() == "absent"


@pytest.mark.unit
@pytest.mark.parametrize(
    "amount,stored", [("100.005", "100.01"), ("-100.005", "-100.01")]
)
@pytest.mark.parametrize("identical", [False, True])
def test_preview_and_noop_use_the_stored_decimal_amount(
    runner: CliRunner,
    balance_cli: BalanceCLI,
    amount: str,
    stored: str,
    identical: bool,
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance(
        "acct_a", day, Decimal(stored if identical else "0"), actor="cli"
    )
    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True, minus="-"),
        ),
        patch(
            "typer.confirm",
            side_effect=AssertionError("unexpected prompt") if identical else None,
            return_value=True,
        ),
    ):
        args = ["assert", "acct_a", "2026-01-31"]
        if amount.startswith("-"):
            args.append("--")
        result = invoke(runner, *args, amount)
    assert result.exit_code == 0, result.output
    if not identical:
        after = next(
            line for line in result.output.splitlines() if "After balance" in line
        )
        assert stored in after and amount not in after
    row = service.get_assertion("acct_a", day)
    assert row is not None and row.balance == Decimal(stored)


@pytest.mark.unit
@pytest.mark.parametrize("operation", ["assert", "assertion-delete"])
def test_existing_assertion_requires_terminal_or_yes(
    runner: CliRunner, balance_cli: BalanceCLI, operation: str
) -> None:
    service, _ = balance_cli
    service.assert_balance("acct_a", date(2026, 1, 31), Decimal("100"), actor="cli")
    args = [operation, "acct_a", "2026-01-31"]
    if operation == "assert":
        args.append("200")
    result = invoke(runner, *args)
    assert result.exit_code == 1, result.output
    assert "--yes" in result.output
    row = service.get_assertion("acct_a", date(2026, 1, 31))
    assert row is not None and row.balance == Decimal("100")


@pytest.mark.unit
@pytest.mark.parametrize("operation", ["assert", "assertion-delete"])
@pytest.mark.parametrize("accept", [True, False])
def test_confirmation_previews_exact_state_outside_database(
    runner: CliRunner, balance_cli: BalanceCLI, operation: str, accept: bool
) -> None:
    service, active = balance_cli
    service.assert_balance(
        "acct_a", date(2026, 1, 31), Decimal("100"), notes="old note", actor="cli"
    )
    args = [operation, "acct_a", "2026-01-31"]
    if operation == "assert":
        args.extend(["200", "--notes", "new note"])

    def confirm(*args: object, **kwargs: object) -> bool:
        assert not active
        return accept

    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        ),
        patch("typer.confirm", confirm),
    ):
        result = invoke(runner, *args)
    assert result.exit_code == 0, result.output
    for value in ["Joint Checking", "2026-01-31", "100.00", "old note"]:
        assert value in result.output
    row = service.get_assertion("acct_a", date(2026, 1, 31))
    if not accept:
        assert row is not None and row.balance == Decimal("100")
    elif operation == "assert":
        assert "200" in result.output and "new note" in result.output
        assert (
            row is not None
            and row.balance == Decimal("200")
            and row.notes == "new note"
        )
    else:
        assert "absent" in result.output
        assert row is None


@pytest.mark.unit
def test_new_identical_and_missing_deletion_do_not_prompt(
    runner: CliRunner, balance_cli: BalanceCLI
) -> None:
    service, _ = balance_cli
    with patch("typer.confirm", side_effect=AssertionError("unexpected prompt")):
        assert invoke(runner, "assert", "acct_a", "2026-01-31", "100").exit_code == 0
        assert invoke(runner, "assert", "acct_a", "2026-01-31", "100").exit_code == 0
        assert invoke(runner, "assertion-delete", "acct_a", "2026-02-28").exit_code == 0
    row = service.get_assertion("acct_a", date(2026, 1, 31))
    assert row is not None and row.balance == Decimal("100")


@pytest.mark.unit
@pytest.mark.parametrize("operation", ["assert", "assertion-delete"])
def test_changed_assertion_refuses_confirmed_mutation(
    runner: CliRunner, balance_cli: BalanceCLI, operation: str
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("100"), actor="cli")

    def confirm(*args: object, **kwargs: object) -> bool:
        service.assert_balance("acct_a", day, Decimal("300"), actor="cli")
        return True

    args = [operation, "acct_a", "2026-01-31"]
    if operation == "assert":
        args.append("200")
    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        ),
        patch("typer.confirm", confirm),
    ):
        result = invoke(runner, *args)
    assert result.exit_code == 1, result.output
    assert "changed" in result.output
    row = service.get_assertion("acct_a", day)
    assert row is not None and row.balance == Decimal("300")


@pytest.mark.unit
def test_notes_only_change_requires_confirmation(
    runner: CliRunner, balance_cli: BalanceCLI
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("100"), notes="keep", actor="cli")
    result = invoke(
        runner, "assert", "acct_a", "2026-01-31", "100", "--notes", "replace"
    )
    assert result.exit_code == 1, result.output
    row = service.get_assertion("acct_a", day)
    assert row is not None and row.notes == "keep"


@pytest.mark.unit
@pytest.mark.parametrize("yes", [True, False])
@pytest.mark.parametrize("args,stored", [([], "keep"), (["--notes", ""], None)])
def test_corrected_amount_keeps_or_clears_the_note(
    runner: CliRunner,
    balance_cli: BalanceCLI,
    args: list[str],
    stored: str | None,
    yes: bool,
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("100"), notes="keep", actor="cli")
    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        ),
        patch("typer.confirm", return_value=True),
    ):
        result = invoke(
            runner,
            *["assert", "acct_a", "2026-01-31", "200", *args],
            *(["--yes"] if yes else []),
        )
    assert result.exit_code == 0, result.output
    if not yes:
        after = next(
            line for line in result.output.splitlines() if "After notes" in line
        )
        assert repr(stored) in after
    row = service.get_assertion("acct_a", day)
    assert row is not None and row.balance == Decimal("200")
    assert row.notes == stored


@pytest.mark.unit
def test_repeating_an_amount_without_its_note_does_not_prompt(
    runner: CliRunner, balance_cli: BalanceCLI
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("100"), notes="keep", actor="cli")
    with patch("typer.confirm", side_effect=AssertionError("unexpected prompt")):
        result = invoke(runner, "assert", "acct_a", "2026-01-31", "100")
    assert result.exit_code == 0, result.output
    row = service.get_assertion("acct_a", day)
    assert row is not None and row.notes == "keep"


@pytest.mark.unit
@pytest.mark.parametrize("operation", ["assert", "assertion-delete"])
def test_yes_skips_prompt_and_preserves_validation(
    runner: CliRunner, balance_cli: BalanceCLI, operation: str
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("100"), actor="cli")
    args = [operation, "acct_a", "2026-01-31", "--yes"]
    if operation == "assert":
        args.append("200")
    with patch("typer.confirm", side_effect=AssertionError("unexpected prompt")):
        result = invoke(runner, *args)
    assert result.exit_code == 0, result.output
    row = service.get_assertion("acct_a", day)
    if operation == "assert":
        assert row is not None and row.balance == Decimal("200")
        invalid = invoke(runner, "assert", "missing", "2026-01-31", "200", "--yes")
        assert invalid.exit_code == 1, invalid.output
        assert service.get_assertion("missing", day) is None
    else:
        assert row is None


@pytest.mark.unit
def test_delete_names_the_merged_balances_it_takes_too(
    runner: CliRunner, balance_cli: BalanceCLI, db: Database
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("10"), actor="cli")
    db.execute(
        "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "
        "VALUES ('acct_old', ?, 20)",
        [day],
    )
    db.execute("""INSERT INTO app.account_link_decisions
        (decision_id, provisional_account_id, candidate_account_id, status,
         decided_by, decided_at)
        VALUES ('dec_1', 'acct_old', 'acct_a', 'accepted', 'user', NOW())""")
    for name in ("int_accounts__survivors", "int_balance_assertions__merged"):
        install_prep_view(db, name)
    with (
        patch(
            "moneybin.cli.commands.accounts.balance.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        ),
        patch("typer.confirm", return_value=True),
    ):
        result = invoke(runner, "assertion-delete", "acct_a", "2026-01-31")
    assert result.exit_code == 0, result.output
    assert "1 for this date from merged accounts" in result.output
    assert db.execute("SELECT COUNT(*) FROM app.balance_assertions").fetchone() == (0,)


@pytest.mark.unit
def test_json_reports_each_assertion_change(
    runner: CliRunner, balance_cli: BalanceCLI
) -> None:
    """The same fields as `accounts_balance_assert`, with an id that undoes it."""

    def change(*args: str) -> tuple[dict[str, str], list[str]]:
        result = invoke(runner, *args, "--output", "json")
        assert result.exit_code == 0, result.output
        document = json.loads(result.stdout)
        assert document["data"].pop("account_id") == "acct_a"
        assert document["data"].pop("as_of") == "2026-01-31"
        return document["data"], document["actions"]

    on = ("acct_a", "2026-01-31")
    data, actions = change("assert", *on, "10.00")
    assert (data["prior_state"], data["state"]) == ("absent", "present")
    assert actions == [f"Undo with: moneybin system audit undo {data['operation_id']}"]
    data, _ = change("assert", *on, "20.00", "--yes")
    assert (data["prior_state"], data["state"]) == ("present", "present")
    data, _ = change("assertion-delete", *on, "--yes")
    assert (data["prior_state"], data["state"]) == ("present", "absent")
    data, actions = change("assertion-delete", *on, "--yes")
    assert (data["prior_state"], data["state"]) == ("absent", "absent")
    assert (data["operation_id"], actions) == (None, [])


@pytest.mark.unit
@pytest.mark.parametrize("args", [("assert", "20.00"), ("assertion-delete",)])
def test_json_refuses_an_unconfirmed_change(
    runner: CliRunner, balance_cli: BalanceCLI, args: tuple[str, ...]
) -> None:
    service, _ = balance_cli
    day = date(2026, 1, 31)
    service.assert_balance("acct_a", day, Decimal("10.00"), actor="cli")

    command, *amount = args
    result = invoke(runner, command, "acct_a", "2026-01-31", *amount, "-o", "json")

    assert result.exit_code == 1, result.output
    error = json.loads(result.stdout)["error"]
    assert error["code"] == error_codes.MUTATION_CONFIRMATION_REQUIRED
    kept = service.get_assertion("acct_a", day)
    assert kept is not None and kept.balance == Decimal("10.00")
