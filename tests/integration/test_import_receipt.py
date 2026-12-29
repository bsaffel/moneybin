"""What `import files` and `import confirm` say once a file has loaded."""

from __future__ import annotations

import json
import shlex
import shutil
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner, Result

import moneybin.database as db_module
from moneybin.cli.main import app
from moneybin.database import Database, get_database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from tests.moneybin.pdf_statement_fixtures import write_card_statement_pdf

pytestmark = pytest.mark.integration

_QFX = Path(__file__).parents[1] / "fixtures" / "sample_statement.qfx"
_TILLER_HEADER = (
    "Date,Description,Category,Amount,Account,Account #,Institution,Transaction ID\n"
)


@pytest.fixture(autouse=True)
def profile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A fresh encrypted profile that every command opens."""
    store = MagicMock()
    store.get_key.return_value = "integration-test-key-0123456789abcdef"
    path = tmp_path / "receipt.duckdb"
    Database(path, secret_store=store, read_only=False).close()
    settings = MagicMock()
    settings.database.path = path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    monkeypatch.setattr("moneybin.database.SecretStore", lambda: store)
    monkeypatch.setattr(db_module, "_migration_check_done", set[Path]())
    monkeypatch.setattr(db_module, "_cached_encryption_key", None)
    monkeypatch.setattr(db_module, "_active_write_conn", None)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: tmp_path / "privacy"
    )
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    monkeypatch.setenv("COLUMNS", "200")


@pytest.fixture
def qfx(tmp_path: Path) -> Path:
    return Path(shutil.copy(_QFX, tmp_path))


@pytest.fixture
def csv(tmp_path: Path) -> Path:
    path = tmp_path / "known.csv"
    path.write_text(
        _TILLER_HEADER
        + "01/05/2026,Coffee,Dining,-4.50,Everyday,1234,Example Bank,t-1\n"
        "notadate,Tea,Dining,-3.00,Everyday,1234,Example Bank,t-2\n"
        "02/06/2026,Paycheck,Income,100.00,Everyday,1234,Example Bank,t-3\n"
    )
    return path


def _run(*args: object) -> Result:
    return CliRunner().invoke(app, [str(a) for a in args])


def _import(*args: object) -> Result:
    return _run("import", "files", *args)


def _steps(result: Result) -> dict[str, list[str]]:
    """Each printed next step: its label, and the command as arguments."""
    steps: dict[str, list[str]] = {}
    for line in result.stdout.splitlines():
        if ": moneybin " in line:
            label, command = line[2:].rsplit(": moneybin ", 1)
            steps[label] = shlex.split(command)
    return steps


def _raw_rows() -> int:
    with get_database(read_only=True) as db:
        row = db.execute(
            "SELECT (SELECT COUNT(*) FROM raw.ofx_transactions)"
            " + (SELECT COUNT(*) FROM raw.tabular_transactions)"
        ).fetchone()
    assert row is not None
    return row[0]


def test_a_fresh_csv_and_qfx_end_with_a_report_and_an_undo_that_run(
    csv: Path, qfx: Path
) -> None:
    result = _import(csv, qfx)

    assert result.exit_code == 0, result.output
    assert "Test Bank Checking" in result.stdout
    assert "no currency, so not in your totals" in result.stdout
    assert "2026-01-05 to 2026-02-06" in result.stdout
    assert "2025-01-02 to 2025-01-20" in result.stdout
    assert "1 row MoneyBin could not read (data row 2)" in result.stdout

    steps = _steps(result)
    report = _run(*steps["See cash flow for these dates"], "--output", "json")
    assert report.exit_code == 0, report.output
    assert {r["account_name"] for r in json.loads(report.stdout)["data"]} >= {
        "Test Bank Checking"
    }

    assert _raw_rows() == 5
    for name, left in (("known.csv", 3), ("sample_statement.qfx", 0)):
        undone = _run(*steps[f"Undo {name}"], "--yes")
        assert undone.exit_code == 0, undone.output
        assert _raw_rows() == left


def test_a_repeat_describes_the_earlier_import_and_offers_no_undo(qfx: Path) -> None:
    _import(qfx, "--no-refresh")

    result = _import(qfx, "--no-refresh")

    assert result.exit_code == 0, result.output
    assert "Already imported, nothing to do" in result.stdout
    assert "Test Bank Checking" in result.stdout
    assert "2025-01-02 to 2025-01-20" in result.stdout
    assert not any(label.startswith("Undo") for label in _steps(result))


def test_a_saved_file_whose_refresh_failed_says_what_landed_and_how_to_go_on(
    qfx: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    failed = RefreshResult(applied=False, duration_seconds=None, error="SQLMeshError")
    monkeypatch.setattr(
        "moneybin.services.import_service._refresh", MagicMock(return_value=failed)
    )

    result = _import(qfx)

    assert result.exit_code == 1
    assert "Test Bank Checking" in result.stdout
    assert ", USD" in result.stdout
    assert "2025-01-02 to 2025-01-20" in result.stdout
    steps = _steps(result)
    assert steps["Rebuild your reports; do not import again"] == ["refresh"]
    assert "Then see cash flow for these dates" in steps

    # Trying the file again, as the failure invites, must not read as rebuilt.
    again = _import(qfx)
    assert again.exit_code == 1
    assert "Rebuild your reports; do not import again" in _steps(again)

    assert _run(*steps["Undo this import"], "--yes").exit_code == 0
    assert _raw_rows() == 0


def test_one_known_currency_offers_the_exact_home_currency_command(qfx: Path) -> None:
    result = _import(qfx, "--no-refresh")

    command = _steps(result)["All your accounts use USD. Make it your home currency"]
    assert command == ["profile", "set", "home_currency", "USD"]
    assert "All your accounts use" in result.stdout

    # Nothing sets it unasked, and the offer ends once someone chooses.
    with get_database(read_only=False) as db:
        settings = ProfileSettingsRepo(db)
        assert settings.get_home_currency() is None
        settings.set_home_currency("EUR", actor="test")
    assert "home currency" not in _import(qfx, "--no-refresh").stdout


def test_mixed_and_missing_currencies_leave_the_code_to_the_person(
    qfx: Path, csv: Path
) -> None:
    result = _import(qfx, csv, "--no-refresh")

    [(label, command)] = [
        (label, command)
        for label, command in _steps(result).items()
        if "home currency" in label
    ]
    assert "use USD, and some have none, so totals stay separate" in label
    assert command[-1] == "<CODE>"


def test_an_account_no_refresh_has_read_still_counts_as_missing_a_currency(
    qfx: Path, csv: Path
) -> None:
    _import(csv, "--no-refresh")

    [label] = [x for x in _steps(_import(qfx, "--no-refresh")) if "home currency" in x]

    assert "use USD, and some have none" in label


def test_rows_that_all_state_a_currency_leave_none_missing(tmp_path: Path) -> None:
    path = tmp_path / "trip.csv"
    path.write_text(
        "Date,Amount,Description,Currency\n"
        "2026-01-05,-4.50,Coffee,EUR\n2026-01-06,-3.00,Tea,USD\n"
    )

    result = _run(
        *("import", "confirm", path, "--accept", "--no-refresh"),
        *("--new-account", "Trip"),
    )

    [label] = [x for x in _steps(result) if "home currency" in x]
    assert "use EUR and USD, so totals stay separate" in label


def test_quiet_keeps_the_receipt_and_drops_the_next_steps(qfx: Path) -> None:
    result = _import(qfx, "--no-refresh", "--quiet")

    assert "2025-01-02 to 2025-01-20" in result.stdout
    assert _steps(result) == {}


def test_a_replayed_pdf_names_its_saved_signs_and_where_to_review_them(
    tmp_path: Path,
) -> None:
    january = _import(write_card_statement_pdf(tmp_path), "--confirm", "--no-refresh")
    assert january.exit_code == 0, january.output
    assert "Saved with this statement's layout" not in january.stdout
    february = write_card_statement_pdf(tmp_path, month="02")

    result = _import(february, "--no-refresh", "--account-binding", "@0=new")

    assert result.exit_code == 0, result.output
    assert "Saved with this statement's layout: negative_is_income" in result.stdout
    shown = _run(*_steps(result)["Review the saved signs"])
    assert shown.exit_code == 0, shown.output
    assert "negative_is_income" in shown.stdout


def test_json_carries_the_same_facts_and_steps(qfx: Path) -> None:
    body = json.loads(_import(qfx, "--no-refresh", "--output", "json").stdout)

    [row] = body["data"]["files"]
    [account] = row["accounts"]
    assert account["account_name"].startswith("Test Bank Checking")
    assert (account["currencies"], account["rows_without_currency"]) == (["USD"], 0)
    assert (row["date_from"], row["date_to"]) == ("2025-01-02", "2025-01-20")
    assert body["summary"]["sensitivity"] == "medium"
    assert any(f"import revert {row['import_id']}" in a for a in body["actions"])


def test_import_confirm_ends_the_same_way(tmp_path: Path) -> None:
    path = tmp_path / "new.csv"
    path.write_text("Date,Amount,Description\n2026-01-05,-4.50,Coffee\n")

    result = _run(
        *("import", "confirm", path, "--accept", "--no-refresh"),
        *("--new-account", "Vacation Fund"),
    )

    assert result.exit_code == 0, result.output
    assert "Vacation Fund" in result.stdout
    assert "2026-01-05 to 2026-01-05" in result.stdout
    steps = _steps(result)
    assert "Then see cash flow for these dates" in steps
    choose = steps["None of your accounts has a currency yet. Choose a home currency"]
    assert choose == ["profile", "set", "home_currency", "<CODE>"]
    assert _run(*steps["Undo this import"], "--yes").exit_code == 0
    assert _raw_rows() == 0
