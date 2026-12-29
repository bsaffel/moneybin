"""CLI-layer tests for `moneybin demo` (arg parsing, exit codes, output).

Business logic (DemoService) is mocked; the real orchestration is tested in
test_demo_service.py and the e2e suite.
"""

import dataclasses
import json
from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.cli.output import UNKNOWN_CURRENCY
from moneybin.cli.render import MINUS
from moneybin.services.demo_service import DemoCurrencySegment, DemoResult

runner = CliRunner()


def _fake_result(**overrides: Any) -> DemoResult:
    base = DemoResult(
        profile="demo",
        persona="basic",
        seed=42,
        account_count=2,
        transaction_count=900,
        categorized_count=850,
        doctor_failing=0,
        doctor_failing_names=[],
        doctor_warning_names=[],
        net_worth=Decimal("12345.67"),
        total_assets=Decimal("20000.00"),
        total_liabilities=Decimal("7654.33"),
        per_currency=[_segment("USD", "12345.67")],
        previous_default="personal",
        start_date=date(2023, 1, 1),
        end_date=date(2025, 12, 31),
    )
    return dataclasses.replace(base, **overrides)


def _segment(code: str | None, net_worth: str) -> DemoCurrencySegment:
    return DemoCurrencySegment(
        currency_code=code,
        net_worth=Decimal(net_worth),
        total_assets=Decimal(net_worth),
        total_liabilities=Decimal("0.00"),
        account_count=1,
    )


def _multi_currency_result() -> DemoResult:
    """The shape DemoService returns for a profile holding two currencies."""
    return _fake_result(
        net_worth=None,
        total_assets=None,
        total_liabilities=None,
        per_currency=[_segment("EUR", "29668.74"), _segment("GBP", "-1278.75")],
    )


def _patch_service(mocker: Any, result: DemoResult) -> Any:
    svc = mocker.patch("moneybin.services.demo_service.DemoService").return_value
    svc.profile_has_data.return_value = False
    svc.run.return_value = result
    return svc


@pytest.mark.unit
def test_demo_runs_and_prints_networth(mocker: Any) -> None:
    svc = _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes"])
    assert result.exit_code == 0, result.output
    assert "12,345.67" in result.output
    assert "Reporting timezone" in result.output and "UTC" in result.output
    svc.run.assert_called_once()


@pytest.mark.unit
def test_demo_labels_the_single_currency_net_worth_too(mocker: Any) -> None:
    """Requirement 9: a single-currency total still names its currency.

    The single-total branch printed `Net worth: 211,413.05` with no currency,
    unlike the multi-currency branch's `Net worth (EUR):` — `per_currency`
    always carries the one segment behind the combined scalar, so the label
    is available without inventing anything.
    """
    _patch_service(mocker, _fake_result())

    result = runner.invoke(app, ["demo", "--yes"])

    assert result.exit_code == 0, result.output
    assert "Net worth (USD):" in result.output


@pytest.mark.unit
def test_demo_formats_its_headline_the_way_networth_does(mocker: Any) -> None:
    """Requirements 3 and 11: one labelled block, one money formatter.

    This command's own comment said its bare-`Decimal` amounts matched
    `reports networth` for coherence. That command moved onto `format_money`
    and this one did not, so the two printed the same quantity two ways.
    """
    _patch_service(mocker, _multi_currency_result())

    result = runner.invoke(app, ["demo", "--yes"])

    assert result.exit_code == 0, result.output
    assert "Net worth (EUR):" in result.output
    assert "29,668.74" in result.output
    assert f"{MINUS}1,278.75" in result.output


@pytest.mark.unit
def test_demo_json_uses_standard_envelope(mocker: Any) -> None:
    _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    # Standard CLI/MCP envelope shape, not a hand-rolled dict.
    assert "data" in envelope
    assert "summary" in envelope
    assert envelope["data"]["profile"] == "demo"
    assert envelope["data"]["net_worth"] == "12345.67"
    assert envelope["data"]["transaction_count"] == 900


@pytest.mark.unit
def test_demo_json_never_prompts_for_an_existing_demo_profile(mocker: Any) -> None:
    """Agents cannot answer a rebuild prompt, so JSON refuses before a write."""
    svc = _patch_service(mocker, _fake_result())
    svc.profile_has_data.return_value = True
    confirm = mocker.patch("typer.confirm")

    result = runner.invoke(app, ["demo", "--output", "json"])

    assert result.exit_code == 1, result.output
    assert json.loads(result.stdout)["error"] is not None
    confirm.assert_not_called()
    svc.run.assert_not_called()


@pytest.mark.unit
def test_demo_prints_every_currency_when_there_is_no_single_total(
    mocker: Any,
) -> None:
    """A multi-currency profile has no one number — show each currency instead."""
    _patch_service(mocker, _multi_currency_result())
    result = runner.invoke(app, ["demo", "--yes"])
    assert result.exit_code == 0, result.output
    assert "EUR" in result.output
    assert "29,668.74" in result.output
    assert "GBP" in result.output
    assert f"{MINUS}1,278.75" in result.output
    # The bare "Net worth: None" that a null scalar would otherwise render.
    assert "None" not in result.output


@pytest.mark.unit
def test_demo_json_carries_null_scalar_and_per_currency(mocker: Any) -> None:
    """`null` is an answer here, not a missing key — and never the string "None"."""
    _patch_service(mocker, _multi_currency_result())
    result = runner.invoke(app, ["demo", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"]["net_worth"] is None
    assert envelope["data"]["total_assets"] is None
    assert envelope["data"]["per_currency"] == [
        {
            "currency_code": "EUR",
            "net_worth": "29668.74",
            "total_assets": "29668.74",
            "total_liabilities": "0.00",
            "account_count": 1,
        },
        {
            "currency_code": "GBP",
            "net_worth": "-1278.75",
            "total_assets": "-1278.75",
            "total_liabilities": "0.00",
            "account_count": 1,
        },
    ]


@pytest.mark.unit
def test_demo_json_doctor_failure_exits_nonzero(mocker: Any) -> None:
    """JSON carries the same failed doctor outcome and process signal as text."""
    _patch_service(
        mocker,
        _fake_result(doctor_failing=1, doctor_failing_names=["schema"]),
    )

    result = runner.invoke(app, ["demo", "--yes", "--output", "json"])

    assert result.exit_code == 1, result.output
    assert json.loads(result.stdout)["data"]["doctor_failing"] == 1


@pytest.mark.unit
def test_demo_renders_the_unknown_currency_segment(mocker: Any) -> None:
    """`reports.net_worth_currencies` pools unknown-currency accounts into one segment.

    Only its currency_code is null — the summed totals over that segment's own
    accounts are real numbers (core:net_worth_currencies.total_assets is a
    SUM, never NULL, for a group that exists at all).
    """
    unknown = _segment(None, "5.00")
    _patch_service(
        mocker,
        _fake_result(
            net_worth=None,
            total_assets=None,
            total_liabilities=None,
            per_currency=[_segment("EUR", "10.00"), unknown],
        ),
    )
    result = runner.invoke(app, ["demo", "--yes"])
    assert result.exit_code == 0, result.output
    # The shared token, not a spelling of demo's own — `UNKNOWN_CURRENCY`
    # exists because the currency slot had grown one per command.
    assert UNKNOWN_CURRENCY in result.output
    assert "None" not in result.output
    assert "unknown" not in result.output


@pytest.mark.unit
def test_demo_json_unknown_segment_carries_a_null_currency_code(
    mocker: Any,
) -> None:
    _patch_service(
        mocker,
        _fake_result(
            net_worth=None,
            total_assets=None,
            total_liabilities=None,
            per_currency=[_segment(None, "5.00")],
        ),
    )
    result = runner.invoke(app, ["demo", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"]["per_currency"] == [
        {
            "currency_code": None,
            "net_worth": "5.00",
            "total_assets": "5.00",
            "total_liabilities": "0.00",
            "account_count": 1,
        }
    ]


@pytest.mark.unit
def test_demo_json_single_currency_still_carries_its_segment(mocker: Any) -> None:
    _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--output", "json"])
    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"]["net_worth"] == "12345.67"
    assert [s["currency_code"] for s in envelope["data"]["per_currency"]] == ["USD"]


@pytest.mark.unit
def test_demo_dirty_doctor_exits_nonzero(mocker: Any) -> None:
    _patch_service(
        mocker,
        _fake_result(doctor_failing=2, doctor_failing_names=["dedup", "orphans"]),
    )
    result = runner.invoke(app, ["demo", "--yes"])
    assert result.exit_code == 1


@pytest.mark.unit
def test_demo_rejects_unknown_persona(mocker: Any) -> None:
    _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--persona", "tycoon"])
    assert result.exit_code == 2  # usage error


@pytest.mark.unit
def test_demo_rejects_the_global_profile_flag(mocker: Any) -> None:
    # The global -p/--profile was parsed and applied, then silently discarded by
    # demo (which always targets `demo`). Accept-and-ignore is invisible magic —
    # say no instead.
    svc = _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["--profile", "my-real-money", "demo", "--yes"])
    assert result.exit_code == 2  # usage error
    svc.run.assert_not_called()


@pytest.mark.unit
def test_demo_has_no_profile_flag(mocker: Any) -> None:
    # demo always targets the dedicated `demo` profile — it must not be
    # pointable at an arbitrary (possibly real) profile.
    _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--profile", "my-real-money"])
    assert result.exit_code == 2  # unknown option


@pytest.mark.unit
def test_demo_declining_rebuild_aborts(mocker: Any) -> None:
    svc = _patch_service(mocker, _fake_result())
    svc.profile_has_data.return_value = True  # existing demo data
    result = runner.invoke(app, ["demo"], input="n\n")  # decline the prompt
    assert result.exit_code != 0
    svc.run.assert_not_called()


@pytest.mark.unit
def test_demo_first_run_needs_no_yes_and_no_prompt(mocker: Any) -> None:
    # The most common real path: a first `moneybin demo` with no --yes and nothing
    # to overwrite. There is nothing to lose, so no prompt fires and the run goes
    # straight through with reset_confirmed=False.
    svc = _patch_service(mocker, _fake_result())  # profile_has_data() -> False
    result = runner.invoke(app, ["demo"])
    assert result.exit_code == 0, result.output
    assert svc.run.call_args.kwargs["reset_confirmed"] is False


@pytest.mark.unit
def test_demo_forwards_non_default_args_to_the_service(mocker: Any) -> None:
    svc = _patch_service(mocker, _fake_result())
    result = runner.invoke(
        app,
        ["demo", "--yes", "--persona", "family", "--seed", "7", "--years", "2"],
    )
    assert result.exit_code == 0, result.output
    kwargs = svc.run.call_args.kwargs
    assert kwargs["persona"] == "family"
    assert kwargs["seed"] == 7
    assert kwargs["years"] == 2


@pytest.mark.unit
def test_demo_rejects_a_nonpositive_years(mocker: Any) -> None:
    # `--years -1` used to reach the generator, which computed start_year after
    # end_year and produced zero transactions while still reporting a ready profile.
    svc = _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--years", "-1"])
    assert result.exit_code == 2  # usage error
    svc.run.assert_not_called()


@pytest.mark.unit
def test_demo_quiet_suppresses_status_but_not_the_answer(mocker: Any) -> None:
    _patch_service(mocker, _fake_result())
    result = runner.invoke(app, ["demo", "--yes", "--quiet"])
    assert result.exit_code == 0, result.output
    # The answer is the data — never suppressed.
    assert "12,345.67" in result.stdout
    # Status chatter is.
    assert "Demo profile ready" in result.output
    assert "--profile demo" not in result.output


@pytest.mark.unit
def test_demo_text_receipt_names_the_generated_persona_seed_and_counts(
    mocker: Any,
) -> None:
    """The unpaged receipt must identify the dataset whose answer it prints."""
    _patch_service(mocker, _fake_result(persona="family", seed=81))

    result = runner.invoke(app, ["demo", "--yes"])

    assert result.exit_code == 0, result.output
    assert "Profile:" in result.stdout
    assert "Persona:" in result.stdout
    assert "family" in result.stdout
    assert "Seed:" in result.stdout
    assert "81" in result.stdout
    assert "Transactions saved:" in result.stdout
    assert "900" in result.stdout


@pytest.mark.unit
def test_demo_announces_the_default_profile_switch(mocker: Any) -> None:
    # Demo repoints every later command at itself; that must not happen silently.
    _patch_service(mocker, _fake_result(previous_default="personal"))
    result = runner.invoke(app, ["demo", "--yes"])
    assert result.exit_code == 0, result.output
    assert "Default profile is now demo" in result.output
    assert "moneybin profile switch personal" in result.output


@pytest.mark.unit
def test_demo_receipt_names_where_it_wrote_the_inbox(mocker: Any) -> None:
    """The inbox lives outside the data home; the receipt says where."""
    from pathlib import Path

    _patch_service(mocker, _fake_result(inbox_dir=Path("/synthetic/inbox-root/demo")))
    result = runner.invoke(app, ["demo", "--yes"], env={"COLUMNS": "200"})
    assert result.exit_code == 0, result.output
    assert "Import inbox:" in result.stdout
    assert "/synthetic/inbox-root/demo" in result.stdout


@pytest.mark.unit
def test_demo_receipt_names_what_doctor_warns_about(mocker: Any) -> None:
    """A warning leaves the demo ready, but the receipt must not say Clean."""
    warned = _fake_result(doctor_warning_names=["net_worth_stale_balance"])
    _patch_service(mocker, warned)

    text = runner.invoke(app, ["demo", "--yes"])
    envelope = runner.invoke(app, ["demo", "--yes", "--output", "json"])

    assert text.exit_code == 0, text.output
    assert "Demo profile ready" in text.stdout
    assert "1 warning: net_worth_stale_balance" in text.stdout
    assert "Clean" not in text.stdout
    assert json.loads(envelope.stdout)["data"]["doctor_warning_names"] == [
        "net_worth_stale_balance"
    ]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("uv_run", "launcher"), [(True, "uv run moneybin"), (False, "moneybin")]
)
def test_demo_suggestions_open_the_demo_at_its_last_month(
    mocker: Any, monkeypatch: pytest.MonkeyPatch, uv_run: bool, launcher: str
) -> None:
    """Each command stands alone on a line in the form the launching shell can run."""
    if uv_run:
        monkeypatch.setenv("UV_RUN_RECURSION_DEPTH", "1")
    else:
        monkeypatch.delenv("UV_RUN_RECURSION_DEPTH", raising=False)
    _patch_service(
        mocker, _fake_result(doctor_warning_names=["net_worth_stale_balance"])
    )

    result = runner.invoke(app, ["demo", "--yes"])

    assert result.exit_code == 0, result.output
    commands = [
        line[line.index(launcher) :]
        for line in result.stdout.splitlines()
        if "moneybin " in line
    ]
    assert commands == [
        f"{launcher} profile switch personal",
        f"{launcher} --profile demo system doctor",
        f"{launcher} --profile demo reports spending-trend"
        " --from-month 2025-12 --to-month 2025-12",
        f"{launcher} --profile demo reports cash-flow"
        " --from-month 2025-12 --to-month 2025-12 --by category",
        f"{launcher} --profile demo reports net-worth-currencies",
        f"{launcher} --profile demo review",
    ]


@pytest.mark.unit
@pytest.mark.parametrize("stale", [True, False])
def test_demo_explains_its_dates_and_only_a_warning_that_fired(
    mocker: Any, stale: bool
) -> None:
    names = ["net_worth_stale_balance"] if stale else []
    _patch_service(mocker, _fake_result(doctor_warning_names=names))

    text = " ".join(runner.invoke(app, ["demo", "--yes"]).stdout.split())

    assert "The sample data ends on 2025-12-31" in text
    assert ("net_worth_stale_balance warning is expected" in text) is stale
