"""Tests for DemoService orchestration.

The heavy collaborators (generator, refresh/SQLMesh, doctor, net worth) are
mocked here so these stay fast and focused on the orchestration *logic*; the
real end-to-end pipeline is proven by the `moneybin demo` e2e test.
"""

import datetime
import json
import shlex
from collections.abc import Generator
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from moneybin.services.demo_service import (
    DEMO_PROFILE,
    DemoProfileNotOursError,
    DemoRefreshFailedError,
    DemoResult,
    DemoService,
)

_INSERT_TXN = (
    "INSERT INTO raw.tabular_transactions "
    "(transaction_id, source_account_key, transaction_date, amount, "
    "source_file, source_type, source_origin, import_id) "
    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)"
)

_PERSONAS = ("basic", "family", "freelancer", "international")


@pytest.fixture(autouse=True)
def _restore_profile_state() -> Generator[None, None, None]:  # pyright: ignore[reportUnusedFunction]  # pytest autouse fixture
    """DemoService.run switches the process-wide active profile; restore it."""
    from moneybin import config

    original = config._current_profile  # pyright: ignore[reportPrivateUsage]
    try:
        yield
    finally:
        config._current_profile = original  # pyright: ignore[reportPrivateUsage]


@pytest.fixture(scope="session", params=_PERSONAS)
def demo_profile_for_persona(
    request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory
) -> Generator[tuple[Path, DemoResult], None, None]:
    """Build each real persona once for the read-only pipeline assertions."""
    import os

    from moneybin import config

    home = tmp_path_factory.mktemp(f"demo_{request.param}")
    original_home = os.environ.get("MONEYBIN_HOME")
    os.environ["MONEYBIN_HOME"] = str(home)
    config.clear_settings_cache()
    try:
        result = DemoService().run(persona=request.param, seed=42, years=1)
    finally:
        if original_home is None:
            os.environ.pop("MONEYBIN_HOME", None)
        else:
            os.environ["MONEYBIN_HOME"] = original_home
        config.clear_settings_cache()
    yield home, result


@pytest.fixture
def built_demo_profile(
    demo_profile_for_persona: tuple[Path, DemoResult],
    monkeypatch: pytest.MonkeyPatch,
) -> DemoResult:
    """Activate one immutable, session-built demo profile for a read-only test."""
    from moneybin import config

    home, result = demo_profile_for_persona
    monkeypatch.setenv("MONEYBIN_HOME", str(home))
    config.clear_settings_cache()
    config.set_current_profile(DEMO_PROFILE)
    return result


def _mock_pipeline(
    mocker: Any,
    *,
    net_worth: str | None = "100.00",
    failing: int = 0,
    warning: int = 0,
    segments: list[tuple[str, str]] | None = None,
) -> None:
    """Patch the heavy collaborators DemoService.run imports lazily.

    ``segments`` builds a multi-currency result: several currency rows, the
    real shape ``core:net_worth_currencies`` returns for a profile holding
    more than one currency. Both branches patch the report catalog's
    ``execute`` with a plain ``records`` list of dicts — the same shape
    ``CatalogReportResult.records`` carries.
    """
    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.doctor_service import DoctorReport, InvariantResult

    engine = mocker.patch("moneybin.synthetic.engine.GeneratorEngine")
    engine.return_value.generate.return_value = SimpleNamespace(
        accounts=[SimpleNamespace(currency_code="USD") for _ in range(2)],
        transactions=[object() for _ in range(5)],
        merchant_seeds=[],
        start_date=datetime.date(2024, 1, 1),
        end_date=datetime.date(2024, 12, 31),
    )
    writer = mocker.patch("moneybin.synthetic.writer.SyntheticWriter")
    writer.return_value.write.return_value = {
        "tabular_accounts": 2,
        "tabular_transactions": 5,
    }

    mocker.patch(
        "moneybin.orchestration.refresh.refresh",
        return_value=RefreshResult(applied=True, duration_seconds=0.0),
    )
    invariants = [
        InvariantResult(name=f"chk{i}", status="fail", detail=None, affected_ids=[])
        for i in range(failing)
    ] + [
        InvariantResult(name=f"warn{i}", status="warn", detail=None, affected_ids=[])
        for i in range(warning)
    ]
    doctor = mocker.patch("moneybin.services.doctor_service.DoctorService")
    doctor.return_value.run_all.return_value = DoctorReport(
        invariants=invariants, transaction_count=5
    )

    if segments is not None:
        rows = [
            {
                "currency_code": code,
                "account_count": 1,
                "total_assets": Decimal(value),
                "total_liabilities": Decimal("0.00"),
                "net_worth": Decimal(value),
            }
            for code, value in segments
        ]
    elif net_worth is not None:
        rows = [
            {
                "currency_code": "USD",
                "account_count": 2,
                "total_assets": Decimal("150.00"),
                "total_liabilities": Decimal("50.00"),
                "net_worth": Decimal(net_worth),
            }
        ]
    else:
        rows = []

    catalog = mocker.patch("moneybin.reports._framework.catalog.get_report_catalog")
    catalog.return_value.execute.return_value = SimpleNamespace(records=rows)


def _make_demo_profile(
    *,
    generator_made: bool,
    real_data: bool = False,
    synthetic_transactions: bool = True,
) -> None:
    """Create a `demo` profile, optionally marked generator-made / holding real data.

    `generator_made=True, synthetic_transactions=False` reproduces a run that died
    after `SyntheticWriter` created `synthetic.ground_truth` but before any
    transactions landed — the writer creates that table first.
    """
    from moneybin.config import set_current_profile
    from moneybin.database import get_database
    from moneybin.services.profile_service import ProfileService

    ProfileService().create(DEMO_PROFILE, init_inbox=False)
    set_current_profile(DEMO_PROFILE)
    with get_database(read_only=False) as db:
        if generator_made:
            db.execute("CREATE SCHEMA IF NOT EXISTS synthetic")
            db.execute("CREATE TABLE IF NOT EXISTS synthetic.ground_truth (id VARCHAR)")
            if synthetic_transactions:
                db.execute(
                    _INSERT_TXN,
                    [
                        "s1",
                        "acct",
                        "2025-01-01",
                        "10.00",
                        "synthetic://basic/42/csv",
                        "csv",
                        "syn",
                        "imp1",
                    ],
                )
        if real_data:
            db.execute(
                _INSERT_TXN,
                ["r1", "acct", "2025-01-01", "10.00", "u.csv", "csv", "user", "imp2"],
            )


@pytest.mark.integration
def test_run_populates_fresh_demo_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker, net_worth="12345.67", warning=1)

    result = DemoService().run(persona="basic", seed=42)

    assert isinstance(result, DemoResult)
    assert result.doctor_warning_names == ["warn0"]
    assert result.profile == DEMO_PROFILE
    assert result.account_count == 2
    assert result.transaction_count == 5
    assert result.doctor_failing == 0
    assert result.net_worth == Decimal("12345.67")
    # A fully successful run persists demo as the default profile.
    from moneybin.utils.user_config import get_default_profile

    assert get_default_profile() == DEMO_PROFILE
    # The receipt names where the inbox was written, which is outside the home.
    assert result.inbox_dir is not None
    assert (result.inbox_dir / "inbox").is_dir()


def test_denied_inbox_fails_before_the_fresh_database_is_built(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    """A TCC-style denial on the inbox root fails first, leaving no profile."""
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    denied = PermissionError(1, "Operation not permitted", "/denied/MoneyBin/demo")
    mocker.patch.object(ProfileService, "ensure_inbox", side_effect=denied)
    init_db = mocker.patch("moneybin.database.init_db")

    with pytest.raises(PermissionError) as raised:
        DemoService().run(persona="basic", seed=42)

    assert raised.value.filename == "/denied/MoneyBin/demo"
    init_db.assert_not_called()
    assert not (tmp_path / "profiles" / DEMO_PROFILE).exists()


@pytest.mark.integration
def test_denied_inbox_fails_before_an_existing_database_is_rebuilt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    """On a rerun, the guard reads first, then the inbox, then the rebuild."""
    from moneybin.services.profile_service import ProfileService

    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=True)
    denied = PermissionError(1, "Operation not permitted", "/denied/MoneyBin/demo")
    mocker.patch.object(ProfileService, "ensure_inbox", side_effect=denied)
    rebuild = mocker.patch("moneybin.services.demo_service._rebuild_database")

    with pytest.raises(PermissionError):
        DemoService().run(persona="basic", seed=42, reset_confirmed=True)

    rebuild.assert_not_called()
    assert DemoService().profile_has_data()


@pytest.mark.integration
@pytest.mark.parametrize(
    "writer_counts",
    [
        {"tabular_accounts": 1, "tabular_transactions": 5},
        {"tabular_accounts": 2, "tabular_transactions": 4},
    ],
    ids=["accounts", "transactions"],
)
def test_run_refuses_writer_counts_that_disagree_with_generated_data(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mocker: Any,
    writer_counts: dict[str, int],
) -> None:
    """Demo must fail before transforms when its writer omits generated rows."""
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker)
    writer = mocker.patch("moneybin.synthetic.writer.SyntheticWriter")
    writer.return_value.write.return_value = writer_counts
    refresh = mocker.patch("moneybin.orchestration.refresh.refresh")

    with pytest.raises(
        DemoRefreshFailedError, match="generated rows were not all saved"
    ):
        DemoService().run(persona="basic", seed=42)

    writer.return_value.write.assert_called_once()
    refresh.assert_not_called()


@pytest.mark.integration
def test_run_refuses_missing_net_worth_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker, net_worth=None)

    with pytest.raises(DemoRefreshFailedError, match="net worth unavailable"):
        DemoService().run(persona="basic", seed=42)


@pytest.mark.integration
def test_run_accepts_a_multi_currency_position(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    """A profile holding two currencies has no single total — that is not a failure.

    Demo nulls the headline scalars once a second currency appears
    (multi-currency.md Requirement 5) and reports each currency in
    `per_currency`. Demo used to read that null as a broken refresh, which made
    every multi-currency persona unrunnable.
    """
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker, segments=[("EUR", "2500.00"), ("GBP", "900.00")])

    result = DemoService().run(persona="basic", seed=42)

    assert result.net_worth is None
    assert [(s.currency_code, s.net_worth) for s in result.per_currency] == [
        ("EUR", Decimal("2500.00")),
        ("GBP", Decimal("900.00")),
    ]


@pytest.mark.integration
def test_run_still_reports_a_scalar_for_one_currency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    """The single-currency case — the common one — is unchanged."""
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker, net_worth="12345.67")

    result = DemoService().run(persona="basic", seed=42)

    assert result.net_worth == Decimal("12345.67")
    assert [s.currency_code for s in result.per_currency] == ["USD"]


@pytest.mark.integration
def test_rerun_rebuilds_the_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A generator-made demo profile is rebuilt from scratch (fresh DB), so no
    # stale synthetic rows or derived app-state survive into the new run.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=True)
    _mock_pipeline(mocker)

    DemoService().run(persona="basic", seed=42, reset_confirmed=True)

    from moneybin.database import get_database

    with get_database(read_only=True) as db:
        rows = db.execute("SELECT COUNT(*) FROM raw.tabular_transactions").fetchone()
        # The pre-existing synthetic row is gone — the DB was rebuilt (the
        # generator itself is mocked, so nothing was written back).
        assert rows is not None
        assert rows[0] == 0


@pytest.mark.integration
def test_refuses_demo_profile_holding_real_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=True, real_data=True)
    _mock_pipeline(mocker)  # would succeed if the guard didn't fire first

    with pytest.raises(DemoProfileNotOursError):
        DemoService().run(persona="basic", seed=42, reset_confirmed=True)

    # A refused run must NOT have switched the user's persisted default profile.
    from moneybin.utils.user_config import get_default_profile

    assert get_default_profile() != DEMO_PROFILE


@pytest.mark.integration
def test_refuses_demo_profile_we_did_not_create(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A profile named `demo` holding data but with no generator marker is not
    # ours — rebuilding would destroy data we can't prove is synthetic.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=False, real_data=True)
    _mock_pipeline(mocker)

    with pytest.raises(DemoProfileNotOursError):
        DemoService().run(persona="basic", seed=42, reset_confirmed=True)


@pytest.mark.integration
def test_rebuild_requires_confirmation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=True)
    _mock_pipeline(mocker)

    with pytest.raises(RuntimeError, match="reset not confirmed"):
        DemoService().run(persona="basic", seed=42, reset_confirmed=False)


@pytest.mark.integration
def test_demo_net_worth_covers_every_account(
    built_demo_profile: DemoResult,
) -> None:
    # Demo's one headline answer. It used to print "Net worth: 0.00": every account
    # is carried in `core.fct_balances_daily` only to its OWN last observation, so on
    # the latest date — the one demo's net-worth summary reads — accounts with
    # older statements had already dropped out. The OFX accounts carry a single
    # opening-day balance, so they vanished entirely, and `basic`'s remaining account
    # happened to sit at zero.
    from moneybin.database import get_database

    result = built_demo_profile

    # A real position exists. For one currency that is the scalar; for several
    # the scalar is null by design and each currency carries its own figure.
    assert result.per_currency
    assert any(segment.net_worth != Decimal("0") for segment in result.per_currency)

    with get_database(read_only=True) as db:
        # reports.net_worth is one row per date, already totalled across every
        # currency — SUM() here is over that single matching row, not a
        # cross-currency rollup; a bare LIMIT 1 would answer the same question.
        row = db.execute(
            "SELECT SUM(account_count) FROM reports.net_worth "
            "WHERE balance_date = (SELECT MAX(balance_date) FROM reports.net_worth)"
        ).fetchone()
        assert row is not None
        # Every generated account contributes on the latest date — none aged out.
        assert row[0] == result.account_count


@pytest.mark.integration
def test_demo_has_a_net_worth_total_only_where_one_currency_makes_it_plain(
    built_demo_profile: DemoResult,
) -> None:
    from moneybin.database import get_database
    from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

    currencies = {segment.currency_code for segment in built_demo_profile.per_currency}
    with get_database(read_only=True) as db:
        home = ProfileSettingsRepo(db).get_home_currency()
        row = db.execute(
            "SELECT net_worth FROM reports.net_worth ORDER BY balance_date DESC LIMIT 1"
        ).fetchone()

    assert row is not None
    if len(currencies) == 1:
        assert {home} == currencies
        assert row[0] == built_demo_profile.net_worth
    else:
        assert home is None
        assert row[0] is None


@pytest.mark.integration
def test_demo_ships_a_categorized_profile(
    built_demo_profile: DemoResult,
) -> None:
    # Demo's headline promise. It previously shipped 0% categorized — the generator
    # never taught the engine about the merchants it invented, and doctor's coverage
    # check is warn-only, so the run still reported "clean" while
    # "What did I spend on dining last month?" returned nothing.
    #
    # The floor is deliberately well under what the personas actually reach (~84-93%)
    # so it tracks the real failure — a collapse to zero — rather than churning on
    # every merchant-catalog tweak.
    from moneybin.database import get_database

    result = built_demo_profile

    assert result.transaction_count > 0
    assert result.categorized_count / result.transaction_count > 0.7

    with get_database(read_only=True) as db:
        merchants = db.execute("SELECT COUNT(*) FROM app.user_merchants").fetchone()
        assert merchants is not None
        assert merchants[0] > 0


@pytest.mark.integration
def test_every_printed_suggestion_has_an_answer_either_side_of_new_year(
    built_demo_profile: DemoResult, mocker: Any
) -> None:
    """The sample stays at its own dates while the reader's calendar moves on."""
    from typer.testing import CliRunner

    from moneybin.cli.main import app

    service = mocker.patch("moneybin.services.demo_service.DemoService").return_value
    service.profile_has_data.return_value = False
    service.run.return_value = built_demo_profile
    today = mocker.patch(
        "moneybin.services.profile_settings_service.ProfileSettingsService.today"
    )
    runner = CliRunner()
    receipt = runner.invoke(app, ["demo", "--yes"])
    assert receipt.exit_code == 0, receipt.output
    reports = [
        shlex.split(line[line.index("--profile demo") :])
        for line in receipt.stdout.splitlines()
        if "--profile demo reports" in line
    ]
    assert len(reports) == 3

    year = built_demo_profile.end_date.year
    for day in (datetime.date(year + 1, 12, 31), datetime.date(year + 2, 1, 1)):
        today.return_value = day
        for command in reports:
            answer = runner.invoke(app, [*command, "--output", "json"])
            assert answer.exit_code == 0, answer.output
            assert json.loads(answer.stdout)["data"], (day, command)


@pytest.mark.integration
def test_demo_pipeline_output_is_invisible_to_the_real_data_guard(
    built_demo_profile: DemoResult,
) -> None:
    # The inverse property, driven through the REAL pipeline for every persona.
    # The guard now treats any `app.*` table outside _DEMO_WRITTEN_APP_TABLES as
    # the user's — so if the pipeline ever starts writing another one, demo would
    # refuse to rebuild its OWN profile on the next run. This is the test that
    # catches that in CI rather than in a user's terminal.
    from moneybin.database import get_database
    from moneybin.synthetic.reset import has_non_synthetic_data

    with get_database(read_only=True) as db:
        assert has_non_synthetic_data(db) is False


@pytest.mark.integration
def test_dirty_doctor_does_not_switch_the_default_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A failing doctor is a failed run (the CLI exits 1), so it must not repoint the
    # user's default at a demo profile we just told them is broken.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker, failing=2)

    result = DemoService().run(persona="basic", seed=42)

    assert result.doctor_failing == 2
    assert result.previous_default is None

    from moneybin.utils.user_config import get_default_profile

    assert get_default_profile() != DEMO_PROFILE


@pytest.mark.integration
def test_rebuilds_an_empty_pre_existing_demo_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A real `init_db` seeds app.schema_migrations / app.versions. The not-ours
    # guard counts ANY row as user content, so those two MUST be excluded — else
    # `moneybin demo` would refuse to build on an empty, freshly-created `demo`
    # profile. The unit test for that exclusion runs against the test fixture,
    # which seeds nothing; only a real profile-create proves the exclusion list.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=False)  # real init, no data
    _mock_pipeline(mocker)

    result = DemoService().run(persona="basic", seed=42, reset_confirmed=False)

    assert result.transaction_count == 5


@pytest.mark.integration
def test_refuses_demo_profile_holding_only_securities(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # app.securities is user-authored and needs no transaction behind it. A profile
    # named `demo` holding only a real securities catalog must not be destroyed.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=False)
    _mock_pipeline(mocker)

    from moneybin.database import get_database

    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO app.securities (security_id, name, security_type) "
            "VALUES (?, ?, ?)",
            ["sec_1", "Vanguard S&P 500 ETF", "etf"],
        )

    with pytest.raises(DemoProfileNotOursError):
        DemoService().run(persona="basic", seed=42, reset_confirmed=True)


@pytest.mark.integration
def test_rebuilds_a_demo_directory_with_no_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A profile directory that exists with no database file at all — an interrupted
    # create, or a hand-made dir. There is nothing to guard and nothing to lose, so
    # demo builds it. (The guard checks the db path directly: a write-mode open
    # would silently create the database rather than raise.)
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    from moneybin.config import get_settings

    _make_demo_profile(generator_made=False)
    db_path = get_settings().database.path
    db_path.unlink()
    assert not db_path.exists()

    _mock_pipeline(mocker)
    result = DemoService().run(persona="basic", seed=42, reset_confirmed=False)

    assert result.transaction_count == 5
    assert db_path.exists()


@pytest.mark.integration
def test_registers_a_bare_db_init_demo_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # `moneybin db init --profile demo` leaves a directory + database but no
    # config.yaml, and `ProfileService.create` raises ProfileExistsError off the
    # directory alone. Demo must finish that registration, or it reports success
    # for a profile `profile list` hides and that has no inbox.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    from moneybin.services.profile_service import ProfileService

    profiles = ProfileService()
    _make_demo_profile(generator_made=False)
    (profiles._profile_dir(DEMO_PROFILE) / "config.yaml").unlink()  # pyright: ignore[reportPrivateUsage]
    assert profiles.is_registered(DEMO_PROFILE) is False

    _mock_pipeline(mocker)
    DemoService().run(persona="basic", seed=42, reset_confirmed=True)

    assert profiles.is_registered(DEMO_PROFILE) is True
    assert DEMO_PROFILE in [p["name"] for p in profiles.list()]


@pytest.mark.integration
def test_refuses_an_unregistered_demo_directory_holding_real_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # The data-safety guard must not depend on `ProfileService.create()` raising.
    # `create()` now completes an unregistered bare directory in place, so demo can
    # no longer infer "this profile already existed" from ProfileExistsError — it
    # asks the filesystem instead. Regress that inference and this profile — a hand
    # `db init --profile demo` (database + real securities, no config.yaml) — is
    # silently rebuilt, destroying the user's data.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    from moneybin.database import get_database
    from moneybin.services.profile_service import ProfileService

    profiles = ProfileService()
    _make_demo_profile(generator_made=False)
    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO app.securities (security_id, name, security_type) "
            "VALUES (?, ?, ?)",
            ["sec_1", "Vanguard S&P 500 ETF", "etf"],
        )
    (profiles._profile_dir(DEMO_PROFILE) / "config.yaml").unlink()  # pyright: ignore[reportPrivateUsage]
    assert profiles.is_registered(DEMO_PROFILE) is False

    _mock_pipeline(mocker)
    with pytest.raises(DemoProfileNotOursError):
        DemoService().run(persona="basic", seed=42, reset_confirmed=True)


@pytest.mark.integration
def test_recovers_from_partially_generated_demo_profile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A run that died part-way through generating leaves the `synthetic.ground_truth`
    # marker but no transactions. There is nothing the user could lose, and the CLI
    # never prompts (`profile_has_data` sees no transactions) — so demanding a
    # confirmation here would strand the user with no way to re-run `moneybin demo`.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _make_demo_profile(generator_made=True, synthetic_transactions=False)
    _mock_pipeline(mocker)

    assert DemoService().profile_has_data() is False

    result = DemoService().run(persona="basic", seed=42, reset_confirmed=False)

    assert result.profile == DEMO_PROFILE
    assert result.transaction_count == 5


@pytest.mark.integration
def test_profile_has_data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    svc = DemoService()

    # Nonexistent profile / missing DB → False (no exception).
    assert svc.profile_has_data() is False

    _make_demo_profile(generator_made=True)
    assert svc.profile_has_data() is True


@pytest.mark.integration
def test_raises_on_refresh_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mocker: Any
) -> None:
    # A real crash in matching/transform/categorize must abort demo, not ship a
    # half-built profile. Covers the scan across every stage's own error.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    _mock_pipeline(mocker)

    from moneybin.orchestration.refresh import RefreshResult
    from moneybin.services.refresh_outcome import StageOutcome

    mocker.patch(
        "moneybin.orchestration.refresh.refresh",
        return_value=RefreshResult(
            applied=False,
            duration_seconds=0.0,
            stages=(StageOutcome(step="categorize", ran=True, error="boom"),),
        ),
    )
    # A UserError subclass, not a bare RuntimeError: `refresh()` reports these as
    # returned errors (an anticipated condition), and an unclassified exception
    # would reach the CLI as a traceback with no JSON envelope.
    with pytest.raises(DemoRefreshFailedError, match="Demo refresh failed"):
        DemoService().run(persona="basic", seed=42)

    # A failed run must NOT have switched the user's persisted default profile.
    from moneybin.utils.user_config import get_default_profile

    assert get_default_profile() != DEMO_PROFILE


@pytest.mark.integration
def test_refresh_failure_is_a_classified_user_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # What the CLI actually does with it: classify_user_error() must recognise it,
    # so handle_cli_errors() prints a clean message and exits 1 rather than
    # re-raising an unclassified exception as a traceback.
    monkeypatch.setenv("MONEYBIN_HOME", str(tmp_path))
    from moneybin.errors import UserError, classify_user_error

    err = DemoRefreshFailedError("categorize crashed")

    assert isinstance(err, UserError)
    assert classify_user_error(err) is not None
