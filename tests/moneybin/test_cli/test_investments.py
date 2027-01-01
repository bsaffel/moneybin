"""CLI tests for the top-level ``moneybin investments`` group."""

from __future__ import annotations

import json
import shlex
from collections.abc import Generator
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from typing import Protocol
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from moneybin.cli import pager
from moneybin.cli.main import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.database import Database
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from tests.moneybin.db_helpers import create_core_dim_stub_views, create_core_tables
from tests.moneybin.test_investments.comparison_helpers import seed_account_metadata


def _make_investments_db(tmp_path: Path) -> Database:
    """Build a Database with real raw/app schema + stubbed core.* investment tables.

    ``Database(...)`` runs the real ``init_schemas()`` (raw.manual_investment_transactions,
    app.securities, app.lot_selections, app.import_log, app.audit_log all come
    from that for free); ``core.*`` is SQLMesh-managed in production, so
    ``create_core_tables``/``create_core_dim_stub_views`` stub it for the
    read-path commands. Mirrors ``make_curation_db`` in
    ``_curation_helpers.py`` and ``test_investment_service.py``'s ``db`` fixture.
    """
    mock_store = MagicMock()
    mock_store.get_key.return_value = "test-encryption-key-256bit-placeholder"
    database = Database(
        tmp_path / "investments.duckdb",
        secret_store=mock_store,
        no_auto_upgrade=True,
        read_only=False,
    )
    create_core_tables(database)
    # create_core_dim_stub_views builds core.dim_securities as a faithful
    # passthrough of app.securities (see db_helpers), so `securities list`
    # reflects real `securities add`/`set` writes with no inline patch here.
    create_core_dim_stub_views(database)
    database.conn.execute(
        """
        INSERT INTO core.dim_accounts
            (account_id, account_type, institution_name, source_type)
        VALUES ('acct_brokerage', 'investment', 'Fidelity', 'manual')
        """  # test fixture insert, static SQL
    )
    seed_account_metadata(database, "acct_brokerage", currency="USD")
    return database


def _patch_db(monkeypatch: pytest.MonkeyPatch, database: Database) -> None:
    """Redirect ``get_database`` in every investments CLI module to ``database``.

    The group is a package (``__init__`` + ``lots`` + ``securities``), and each
    module imports ``get_database`` into its own namespace — so patch all three,
    mirroring ``_curation_helpers.patch_db``'s per-module approach.
    """

    @contextmanager
    def _noop_cm(*_a: object, **_kw: object) -> Generator[Database, None, None]:
        yield database

    for module in (
        "moneybin.cli.commands.investments",
        "moneybin.cli.commands.investments.lots",
        "moneybin.cli.commands.investments.securities",
    ):
        monkeypatch.setattr(f"{module}.get_database", _noop_cm)


def _one_line_pager_policy() -> TerminalPolicy:
    """Force the command-owned pager boundary without a real terminal."""
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=True,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=True,
        ascii=True,
        width=20,
        height=1,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )


def _pager_policy(**_kwargs: object) -> TerminalPolicy:
    """Match command policy lookup's keyword shape with a deterministic TTY."""
    return _one_line_pager_policy()


class _PageText(Protocol):
    def __call__(self, text: str, *, color: bool, wide: bool) -> bool: ...


def _capture_page(captured: list[str]) -> _PageText:
    """Return a typed pager stand-in that accepts a complete rendered answer."""

    def _page(text: str, *, color: bool, wide: bool) -> bool:
        del color, wide
        captured.append(text)
        return True

    return _page


def _empty_warning_result(*_args: object, **_kwargs: object) -> SimpleNamespace:
    """Model a service read whose empty answer still needs a disclosure."""
    return SimpleNamespace(
        rows=[],
        warnings=["investment_source_overlap: test disclosure"],
        degraded_reason=None,
    )


@pytest.fixture()
def db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    database = _make_investments_db(tmp_path)
    _patch_db(monkeypatch, database)
    yield database
    database.close()


def _add_security(
    runner: CliRunner,
    *,
    name: str,
    type_: str,
    ticker: str | None = None,
) -> str:
    """Add one security via the real CLI path; return its minted security_id."""
    args = ["investments", "securities", "add", "--name", name, "--type", type_]
    if ticker is not None:
        args += ["--ticker", ticker]
    result = runner.invoke(app, [*args, "--output", "json"])
    assert result.exit_code == 0, result.output
    security_id: str = json.loads(result.stdout)["data"]["security_id"]
    return security_id


@pytest.mark.unit
@pytest.mark.parametrize(
    ("stored", "shown"),
    [
        (Decimal("41.5000000000"), "41.5"),
        (Decimal("60.0000000000"), "60"),
        (Decimal("0E-10"), "0"),
        (Decimal("0.0000000001"), "0.0000000001"),
        (Decimal("1234567.5000000000"), "1234567.5"),
        (Decimal("-10.0000000000"), "-10"),
        (None, None),
    ],
)
def test_share_count_trims_storage_scale_without_rounding(
    stored: Decimal | None, shown: str | None
) -> None:
    """Trailing zeros go; every significant digit stays, ungrouped, never as E-notation."""
    from moneybin.cli.output import share_count

    assert share_count(stored) == shown


# ---------------------------------------------------------------------------
# Help smoke tests
# ---------------------------------------------------------------------------


class TestInvestmentsHelp:
    """--help smoke tests for the group and every subcommand."""

    @pytest.mark.unit
    def test_group_help_lists_subcommands(self, runner: CliRunner) -> None:
        result = runner.invoke(app, ["investments", "--help"])
        assert result.exit_code == 0
        for name in ("add", "list", "holdings", "gains", "lots", "securities"):
            assert name in result.stdout

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "cmd",
        [
            ["investments", "add", "--help"],
            ["investments", "list", "--help"],
            ["investments", "holdings", "--help"],
            ["investments", "gains", "--help"],
            ["investments", "lots", "--help"],
            ["investments", "lots", "list", "--help"],
            ["investments", "lots", "select", "--help"],
            ["investments", "securities", "--help"],
            ["investments", "securities", "list", "--help"],
            ["investments", "securities", "add", "--help"],
            ["investments", "securities", "set", "--help"],
        ],
        ids=lambda c: " ".join(c),
    )
    def test_subcommand_help_exits_cleanly(
        self, runner: CliRunner, cmd: list[str]
    ) -> None:
        result = runner.invoke(app, cmd)
        assert result.exit_code == 0, result.output


# ---------------------------------------------------------------------------
# securities add + add --type buy (happy path, real DB write)
# ---------------------------------------------------------------------------


class TestSecuritiesAddAndBuy:
    """`securities add` then `add --type buy`/`reinvest`, and Req 6 sign errors."""

    @pytest.mark.unit
    def test_securities_add_then_buy_by_ticker_writes_raw_row(
        self, runner: CliRunner, db: Database
    ) -> None:
        security_id = _add_security(
            runner, name="Apple Inc.", type_="equity", ticker="AAPL"
        )

        buy_result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--price",
                "150.00",
                "--amount",
                "-1500.00",
                "--fees",
                "4.95",
            ],
        )
        assert buy_result.exit_code == 0, buy_result.output
        assert "Traceback" not in buy_result.output

        rows = db.conn.execute(
            """
            SELECT type, security_id, quantity, amount, fees
              FROM raw.manual_investment_transactions
             WHERE account_id = ?
            """,  # test read, static SQL
            ["acct_brokerage"],
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][0] == "buy"
        assert rows[0][1] == security_id
        assert rows[0][2] == Decimal("10")
        assert rows[0][3] == Decimal("-1500.00")
        assert rows[0][4] == Decimal("4.95")

    @pytest.mark.unit
    def test_securities_add_json_output_reports_record_id_class(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Same typed-payload requirement as investments_add: the success
        # payload must route through InvestmentSecuritySetPayload, not a bare
        # dict, so the privacy audit trail records the real data class.
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)
        result = runner.invoke(
            app,
            [
                "investments",
                "securities",
                "add",
                "--name",
                "Apple Inc.",
                "--type",
                "equity",
                "--ticker",
                "AAPL",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        assert captured["classes_returned"] == ["record_id"]

    @pytest.mark.unit
    def test_add_json_output_reports_txn_id(
        self, runner: CliRunner, db: Database
    ) -> None:
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--price",
                "150.00",
                "--amount",
                "-1500.00",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        ids = data["data"]["investment_transaction_ids"]
        assert len(ids) == 1
        assert ids[0]

    @pytest.mark.unit
    def test_add_json_output_reports_record_id_class(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # The success payload must route through the typed
        # InvestmentRecordPayload dataclass (not a bare dict), so the privacy
        # audit trail records the real data class instead of
        # classes_returned=[] — same bug class already fixed once in this PR
        # for investments_lots_select.
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--price",
                "150.00",
                "--amount",
                "-1500.00",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        # InvestmentRecordPayload also carries an `error_details` field
        # (AGGREGATE tier) alongside `investment_transaction_ids` (RECORD_ID).
        assert captured["classes_returned"] == ["aggregate", "record_id"]

    @pytest.mark.unit
    def test_add_reinvest_reports_both_rows(
        self, runner: CliRunner, db: Database
    ) -> None:
        _add_security(
            runner, name="Vanguard Total", type_="mutual_fund", ticker="VTSAX"
        )
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "VTSAX",
                "--type",
                "reinvest",
                "--date",
                "2024-03-01",
                "--quantity",
                "5",
                "--price",
                "100.00",
                "--amount",
                "-500.00",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        ids = json.loads(result.stdout)["data"]["investment_transaction_ids"]
        assert len(ids) == 2

        rows = db.conn.execute(
            """
            SELECT type FROM core.fct_investment_transactions
             WHERE investment_transaction_id IN (?, ?)
            """,  # test read, static SQL
            ids,
        ).fetchall()
        assert {r[0] for r in rows} == {"reinvest", "dividend"}

    @pytest.mark.unit
    def test_add_buy_with_positive_amount_surfaces_clean_error(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A sign-rule violation (Req 6) surfaces via UserError, not a traceback."""
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--price",
                "150.00",
                "--amount",
                "1500.00",
            ],
        )
        assert result.exit_code == 1
        assert "Traceback" not in result.output
        assert "Traceback" not in result.stderr
        assert "negative" in result.stderr.lower()

    @pytest.mark.unit
    def test_add_without_currency_stores_no_currency(
        self, runner: CliRunner, db: Database
    ) -> None:
        """An omitted ``--currency`` writes NULL, for core to inherit onto.

        A default of ``"USD"`` here labels a EUR account's lot in dollars before
        ``core.fct_investment_transactions`` gets the chance to inherit the
        account's own currency (multi-currency.md Requirement 3).
        """
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--amount",
                "-1500.00",
            ],
        )
        assert result.exit_code == 0, result.output
        rows = db.conn.execute(
            "SELECT currency_code FROM raw.manual_investment_transactions"
        ).fetchall()
        assert rows == [(None,)]

    @pytest.mark.unit
    def test_add_with_currency_stores_it(self, runner: CliRunner, db: Database) -> None:
        """A supplied ``--currency`` is still stored verbatim."""
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        result = runner.invoke(
            app,
            [
                "investments",
                "add",
                "--account",
                "acct_brokerage",
                "--security",
                "AAPL",
                "--type",
                "buy",
                "--date",
                "2024-01-15",
                "--quantity",
                "10",
                "--amount",
                "-1500.00",
                "--currency",
                "EUR",
            ],
        )
        assert result.exit_code == 0, result.output
        rows = db.conn.execute(
            "SELECT currency_code FROM raw.manual_investment_transactions"
        ).fetchall()
        assert rows == [("EUR",)]


# ---------------------------------------------------------------------------
# investments list
# ---------------------------------------------------------------------------


class TestInvestmentsList:
    """Tests for `investments list`."""

    @pytest.mark.unit
    def test_list_json_returns_rows(self, runner: CliRunner, db: Database) -> None:
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity, amount, currency_code)
            VALUES ('evt_1', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, -1500.00, 'USD')
            """  # test fixture insert, static SQL
        )
        result = runner.invoke(app, ["investments", "list", "--output", "json"])
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert len(data["data"]["rows"]) == 1
        assert data["data"]["rows"][0]["investment_transaction_id"] == "evt_1"

    @pytest.mark.unit
    def test_list_text_renders_without_error(
        self, runner: CliRunner, db: Database
    ) -> None:
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity, amount, currency_code)
            VALUES ('evt_1', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, -1500.00, 'USD')
            """  # test fixture insert, static SQL
        )
        result = runner.invoke(app, ["investments", "list"])
        assert result.exit_code == 0, result.output
        assert "buy" in result.output
        # Requirement 1: the event row was `qty=… amt=…`, which repeats a field
        # name per line and leaves nothing to align on.
        assert "┃" in result.stdout
        for header in ("date", "type", "security", "quantity", "amount", "currency"):
            assert header in result.stdout
        assert "qty=" not in result.stdout
        assert "amt=" not in result.stdout
        # The catalog id is the one column held back, and the frame says so.
        assert "security id" not in result.stdout
        assert "6 of 7 columns shown — --wide for all" in result.stdout

    @pytest.mark.unit
    def test_list_default_view_keeps_the_currency_beside_the_amount(
        self, runner: CliRunner, db: Database
    ) -> None:
        """An amount without its denomination is not an amount.

        This command has no currency filter, so one unfiltered call can render
        events from accounts in different currencies; `multi-currency.md` makes
        the row's own `currency_code` the canonical unit of its `amount`.
        Holding the column back behind `--wide` leaves two rows reading
        `1,500.00` that are not the same quantity, and nothing on screen says
        so. `investments holdings` already keeps it, so dropping it here also
        made two commands in one group disagree.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity, amount, currency_code)
            VALUES ('evt_ccy', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, -1500.00, 'USD')
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "list"])

        assert result.exit_code == 0, result.output
        assert "currency" in result.stdout
        assert "USD" in result.stdout

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("args", "expected_label", "expected_action"),
        [
            (
                ["investments", "list"],
                "No ledger events",
                "Try: moneybin sync status",
            ),
            (
                ["investments", "list", "--type", "sell"],
                "No ledger events",
                "Try: moneybin investments list",
            ),
            (
                ["investments", "holdings"],
                "No positions",
                "Try: moneybin accounts list",
            ),
            (
                ["investments", "holdings", "--account", "acct_brokerage"],
                "No positions",
                "Try: moneybin investments holdings",
            ),
            (
                ["investments", "gains", "--term", "short"],
                "No gains",
                "Try: moneybin investments holdings",
            ),
            (
                ["investments", "lots", "list"],
                "No lots",
                "Try: moneybin investments lots list --all",
            ),
            (
                ["investments", "lots", "list", "--all"],
                "No lots",
                "Try: moneybin investments holdings",
            ),
        ],
    )
    def test_empty_or_filtered_reads_offer_a_scope_changing_action(
        self,
        runner: CliRunner,
        db: Database,
        args: list[str],
        expected_label: str,
        expected_action: str,
    ) -> None:
        """Every finite investment read offers a next command that changes scope."""
        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert expected_label in result.stdout
        assert expected_action in result.stdout

    @pytest.mark.unit
    @pytest.mark.parametrize(
        "args",
        [
            ["investments", "list"],
            ["investments", "holdings"],
            ["investments", "gains"],
            ["investments", "lots", "list"],
        ],
    )
    def test_read_surfaces_report_high_sensitivity(
        self, runner: CliRunner, db: Database, args: list[str]
    ) -> None:
        # CLI must match the MCP-derived tier: cost-basis/proceeds/quantity rows
        # are Tier.HIGH (payloads/investments.py), so the CLI JSON envelope must
        # report "high" — not "medium" — to keep the redaction contract
        # identical across surfaces (cli.md).
        result = runner.invoke(app, [*args, "--output", "json"])
        assert result.exit_code == 0, result.output
        assert json.loads(result.stdout)["summary"]["sensitivity"] == "high"


# ---------------------------------------------------------------------------
# investments holdings, investments gains
# ---------------------------------------------------------------------------


class TestHoldingsAndGains:
    """Tests for `investments holdings` and `investments gains`."""

    @pytest.mark.unit
    def test_holdings_json_carries_no_stale_price_feed_caveat(
        self, runner: CliRunner, db: Database
    ) -> None:
        """Market value ships, so no row may claim it is unavailable."""
        result = runner.invoke(app, ["investments", "holdings", "--output", "json"])
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert data["data"]["warnings"] == []

    @pytest.mark.unit
    def test_holdings_filter_by_security(self, runner: CliRunner, db: Database) -> None:
        kept = _add_security(runner, name="Kept Fund", type_="etf", ticker="KEPT")
        other = _add_security(runner, name="Other Fund", type_="etf", ticker="OTHR")
        db.conn.execute(
            f"""
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            FROM (VALUES ('{kept}'), ('{other}')) AS held(security_id)
            """  # noqa: S608  # test fixture view over ids this test created
        )

        result = runner.invoke(
            app,
            ["investments", "holdings", "--security", "KEPT", "--output", "json"],
        )

        assert result.exit_code == 0, result.output
        rows = json.loads(result.stdout)["data"]["rows"]
        assert [row["security_id"] for row in rows] == [kept]

    @pytest.mark.unit
    def test_holdings_text_renders_value_and_an_unpriced_dash(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """An unpriced position renders "-", never a blank that reads as zero.

        Asks for `--wide` because it asserts on every figure, including the
        valuation status and observation date the default view leaves out.
        """
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            UNION ALL
            SELECT 'acct_brokerage', 'sec_2', 5::DECIMAL(28,10),
                   500.00::DECIMAL(18,2), 100.00::DECIMAL(28,10), 'USD',
                   CAST(NULL AS DECIMAL(18,2)), CAST(NULL AS DECIMAL(18,2)),
                   CAST(NULL AS DATE), CAST(NULL AS VARCHAR), CAST(NULL AS INT),
                   'unpriced', 'reconciled'
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings", "--wide"])
        assert result.exit_code == 0, result.output
        priced = next(li for li in result.output.splitlines() if "sec_1" in li)
        unpriced = next(li for li in result.output.splitlines() if "sec_2" in li)
        # The priced row states every figure; the unpriced one dashes the three
        # it cannot know, rather than blanking them into an apparent zero.
        assert "1,200.00" in priced
        assert "+200.00" in priced
        assert "valued" in priced
        assert "2026-07-15 (0d)" in priced
        assert "unpriced" in unpriced
        # Market value and unrealized gain are the two figures a missing close
        # withholds; the cost basis and average cost are known either way.
        assert unpriced.count("-") == 2
        assert "1,200.00" not in unpriced
        assert "USD" in unpriced

    @pytest.mark.unit
    def test_holdings_default_view_keeps_money_whole_at_eighty_columns(
        self, runner: CliRunner, db: Database
    ) -> None:
        """The curated default fits 80 columns, so no amount folds mid-number.

        Deliberately takes no `wide_terminal`: 80 columns is the contract, and
        the fixture that widens the terminal is what let all nine columns look
        fine in every other test while `1,200.00` rendered as `1,200.` above
        `00` for anyone running a default-sized one.

        A width-measuring fit cannot produce this view — it keeps the first and
        last columns, so it drops `market value`, which is the figure the
        command exists to report.
        """
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        # Contiguous, on one line — a folded amount would split these.
        assert "1,200.00" in result.output
        assert "+200.00" in result.output
        assert "market value" in result.output
        # Every rendered line fits, borders included.
        assert max(len(li) for li in result.output.splitlines()) <= 80
        # The narrowing discloses itself, and names a flag this command has.
        assert "6 of 10 columns shown" in result.output
        assert "--wide" in result.output
        assert "valuation_status" not in result.output

    @pytest.mark.unit
    def test_holdings_default_view_fits_a_carried_forward_row_at_eighty(
        self, runner: CliRunner, db: Database
    ) -> None:
        """The widest status word fits beside a fractional share count.

        A ten-place `41.5000000000` cost the six default columns 85 characters,
        so Rich folded `carried_forward` across two lines at 80.
        """
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   41.5::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   24.0963855422::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-03-02' AS price_date, 'plaid' AS price_source,
                   135::INT AS days_since_observed,
                   'carried_forward' AS valuation_status,
                   'reconciled' AS reconciliation_status
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        assert "carried_forward" in result.output
        assert "41.5 " in result.output
        assert "41.5000000000" not in result.output
        assert max(len(li) for li in result.output.splitlines()) <= 80
        assert "6 of 10 columns shown — --wide for all" in result.output

    @pytest.mark.unit
    def test_holdings_default_view_says_why_a_position_has_no_value(
        self, runner: CliRunner, db: Database
    ) -> None:
        """`-` is two different facts, and the column that separates them stays.

        A position reads `-` either because no close resolved (`unpriced`) or
        because its share count is known wrong (`withheld`) — and the remedies
        differ: one wants a price refresh, the other wants the position fixed.
        The service's own warning tells the reader to "see each row's
        `valuation_status`", so holding that column back behind `--wide` made
        the instruction name something not on screen; `-q` then drops the
        warning too, leaving an unexplained dash and no way to ask why.
        """
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_2' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   NULL::DECIMAL(18,2) AS market_value,
                   NULL::DECIMAL(18,2) AS unrealized_gain,
                   NULL::DATE AS price_date, NULL AS price_source,
                   NULL::INT AS days_since_observed,
                   'unpriced' AS valuation_status,
                   'reconciled' AS reconciliation_status
            """  # test fixture view, literal test data only
        )

        result = runner.invoke(app, ["investments", "holdings", "-q"])

        assert result.exit_code == 0, result.output
        assert "unpriced" in result.stdout
        # The warning is the suppressed half; the row's own status is not.
        assert "valuation_status" not in result.stderr

    @pytest.mark.unit
    def test_holdings_json_degrades_on_an_unreconciled_position(
        self, runner: CliRunner, db: Database
    ) -> None:
        """CLI JSON carries the same machine-readable state the MCP tool does.

        Both surfaces read one service, so the code that says "these numbers
        double-count" must reach both envelopes — a caller scripting the CLI is
        as entitled to branch on it as an agent driving MCP.
        """
        _unreconciled_holdings_view(db)

        result = runner.invoke(app, ["investments", "holdings", "--output", "json"])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["degraded"] is True
        assert payload["summary"]["degraded_reason"].startswith(
            "investment_source_overlap:"
        )
        row = payload["data"]["rows"][0]
        assert row["reconciliation_status"] == "unreconciled"
        assert row["market_value"] is not None

    @pytest.mark.unit
    def test_holdings_text_marks_an_unreconciled_position_under_quiet(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """The figure prints, the row is marked, and the warning names the accounts."""
        _unreconciled_holdings_view(db)

        result = runner.invoke(app, ["investments", "holdings", "-q"])

        assert result.exit_code == 0, result.output
        assert "reconciliation" in result.stdout
        assert "unreconciled" in result.stdout
        assert "2,400.00" in result.stdout
        flat = " ".join(result.stdout.split())
        assert "1 position(s) in 1 account(s) are unreconciled" in flat

    @pytest.mark.unit
    def test_holdings_text_of_a_clean_portfolio_has_no_reconciliation_column(
        self, runner: CliRunner, db: Database
    ) -> None:
        _unreconciled_holdings_view(db, status="reconciled")

        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        assert "reconciliation" not in result.stdout
        assert "investment_source_overlap" not in result.output

    @pytest.mark.unit
    def test_holdings_text_reports_the_stalest_close_as_a_number(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A four-month-old close discloses its age on the portfolio line."""
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-03-02' AS price_date, 'plaid' AS price_source,
                   135::INT AS days_since_observed,
                   'carried_forward' AS valuation_status,
                   'reconciled' AS reconciliation_status
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])
        assert result.exit_code == 0, result.output
        assert "max_days_since_observed=135" in result.output

    @pytest.mark.unit
    def test_holdings_text_dashes_the_stalest_close_when_nothing_is_priced(
        self, runner: CliRunner, db: Database
    ) -> None:
        """An undefined max renders "-", never a 0 that reads as fresh."""
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   CAST(NULL AS DECIMAL(18,2)) AS market_value,
                   CAST(NULL AS DECIMAL(18,2)) AS unrealized_gain,
                   CAST(NULL AS DATE) AS price_date,
                   CAST(NULL AS VARCHAR) AS price_source,
                   CAST(NULL AS INT) AS days_since_observed,
                   'unpriced' AS valuation_status,
                   'reconciled' AS reconciliation_status
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])
        assert result.exit_code == 0, result.output
        assert "max_days_since_observed=-" in result.output

    @pytest.mark.unit
    def test_holdings_text_totals_a_single_currency_portfolio(
        self, runner: CliRunner, db: Database
    ) -> None:
        """One currency across the priced rows — the total prints."""
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            UNION ALL
            SELECT 'acct_brokerage', 'sec_2', 5::DECIMAL(28,10),
                   500.00::DECIMAL(18,2), 100.00::DECIMAL(28,10), 'USD',
                   800.00::DECIMAL(18,2), 300.00::DECIMAL(18,2),
                   DATE '2026-07-15', 'plaid', 0::INT, 'valued', 'reconciled'
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])
        assert result.exit_code == 0, result.output
        assert "market_value=2,000.00 USD" in result.output
        assert "mixed currencies" not in result.output

    @pytest.mark.unit
    def test_holdings_text_refuses_a_mixed_currency_total_with_no_rate(
        self, runner: CliRunner, db: Database
    ) -> None:
        """EUR beside USD and no stored rate — print the split, never a sum."""
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            UNION ALL
            SELECT 'acct_brokerage', 'sec_2', 5::DECIMAL(28,10),
                   500.00::DECIMAL(18,2), 100.00::DECIMAL(28,10), 'EUR',
                   900.00::DECIMAL(18,2), 400.00::DECIMAL(18,2),
                   DATE '2026-07-15', 'plaid', 0::INT, 'valued', 'reconciled'
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])
        assert result.exit_code == 0, result.output
        assert (
            "market_value=- (mixed currencies, no home currency or no rate)"
            in result.output
        )
        assert "USD=1,200.00" in result.output
        assert "EUR=900.00" in result.output
        # The wrong sum must appear nowhere in the output, in either spelling:
        # the footer formats through `format_money` now, so checking only the
        # bare form would let a formatted wrong sum through.
        assert "2100.00" not in result.output
        assert "2,100.00" not in result.output

    @pytest.mark.unit
    def test_holdings_text_shows_the_originals_behind_a_converted_total(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A converted figure never stands alone — the originals print beside it.

        Same two positions as the refusal above, plus the rate that makes the
        pair priceable: 900.00 EUR x 1.10 = 990.00 USD, added to 1200.00 USD.
        """
        ProfileSettingsRepo(db).set_home_currency("USD", actor="test")
        db.execute(
            """
            INSERT INTO raw.exchange_rates
                (from_currency, to_currency, rate_date, rate, source_type, loaded_at)
            VALUES ('EUR', 'USD', DATE '2026-07-15', 1.10, 'frankfurter', NOW())
            """
        )
        db.conn.execute(
            """
            CREATE OR REPLACE VIEW core.dim_holdings AS
            SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
                   10::DECIMAL(28,10) AS quantity,
                   1000.00::DECIMAL(18,2) AS cost_basis,
                   100.00::DECIMAL(28,10) AS average_cost,
                   'USD' AS currency_code,
                   1200.00::DECIMAL(18,2) AS market_value,
                   200.00::DECIMAL(18,2) AS unrealized_gain,
                   DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
                   0::INT AS days_since_observed, 'valued' AS valuation_status,
                   'reconciled' AS reconciliation_status
            UNION ALL
            SELECT 'acct_brokerage', 'sec_2', 5::DECIMAL(28,10),
                   500.00::DECIMAL(18,2), 100.00::DECIMAL(28,10), 'EUR',
                   900.00::DECIMAL(18,2), 400.00::DECIMAL(18,2),
                   DATE '2026-07-15', 'plaid', 0::INT, 'valued', 'reconciled'
            """  # test fixture view, literal test data only
        )
        result = runner.invoke(app, ["investments", "holdings"])
        assert result.exit_code == 0, result.output
        assert "market_value=2,190.00 USD" in result.output
        assert "(converted from USD=1,200.00 EUR=900.00)" in result.output
        # The conversion disclosure is part of the complete finite answer, so
        # it travels with the table into the pager rather than escaping to a
        # separate stderr line after the reader quits it.
        assert "Converted from EUR at 1.10" in result.stdout
        assert "💱" not in result.stdout

    @pytest.mark.unit
    def test_gains_json_degrades_on_a_source_overlap(
        self, runner: CliRunner, db: Database
    ) -> None:
        """Realized gains double-count too, on the surface taxes are filed from."""
        _unreconciled_gain(db)

        result = runner.invoke(app, ["investments", "gains", "--output", "json"])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["degraded"] is True
        assert payload["summary"]["degraded_reason"].startswith(
            "investment_source_overlap:"
        )
        assert payload["data"]["rows"][0]["reconciliation_status"] == "unreconciled"

    @pytest.mark.unit
    def test_gains_text_marks_an_unreconciled_row(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        _unreconciled_gain(db)

        result = runner.invoke(app, ["investments", "gains", "-q"])

        assert result.exit_code == 0, result.output
        assert "reconciliation" in result.stdout
        assert "unreconciled" in result.stdout
        assert "investment_source_overlap" in result.stdout

    @pytest.mark.unit
    def test_gains_json_reports_basis_incomplete_warning(
        self, runner: CliRunner, db: Database
    ) -> None:
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_1', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a', 5,
                    '2024-01-01', '2024-06-12', 950.00, 750.00, 200.00, 'long',
                    'fifo', true, 'USD')
            """  # test fixture insert, static SQL
        )
        result = runner.invoke(app, ["investments", "gains", "--output", "json"])
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert len(data["data"]["rows"]) == 1
        assert data["data"]["warnings"]

    @pytest.mark.unit
    def test_gains_discloses_an_incomplete_basis_even_under_quiet(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A conservative gain may not print as though it were the whole figure.

        `gain` is computed against a basis the row itself knows is a floor, so
        saying so qualifies the answer rather than commenting on the run. This
        command raises no other warning, so the line is not gated on `-q` — the
        1099-B figures would otherwise read as authoritative with nothing on
        screen to say they are not.

        `investments lots list` meets the same requirement with a per-row
        marker in its default view. This table cannot: measured at 80 columns,
        a seventh column folds the disposal date and the security id and breaks
        the marker across three lines. So the marker is declared and reachable
        with `--wide`, and the disclosure itself always prints. Both halves are
        pinned here, because either alone leaves `-q` output silent about it.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_quiet', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a',
                    5, '2024-01-01', '2024-06-12', 950.00, 0.00, 950.00,
                    'long', 'fifo', true, 'USD')
            """  # test fixture insert, static SQL
        )

        quiet = runner.invoke(app, ["investments", "gains", "-q"])

        assert quiet.exit_code == 0, quiet.output
        assert "incomplete cost basis" in quiet.stdout

    @pytest.mark.unit
    def test_gains_pages_its_quiet_basis_disclosure_with_the_rows(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Pager input, rather than stderr after quit, contains the qualification."""
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_paged', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a',
                    5, '2024-01-01', '2024-06-12', 950.00, 0.00, 950.00,
                    'long', 'fifo', true, 'USD')
            """  # test fixture insert, static SQL
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.investments.get_terminal_policy",
            _pager_policy,
        )
        paged: list[str] = []
        monkeypatch.setattr(pager, "page_text", _capture_page(paged))

        result = runner.invoke(app, ["investments", "gains", "-q"])

        assert result.exit_code == 0, result.output
        assert len(paged) == 1
        assert "gain" in paged[0]
        assert "incomplete cost basis" in " ".join(paged[0].split())
        assert "incomplete cost basis" not in result.stderr

    @pytest.mark.unit
    def test_gains_wide_names_which_rows_have_an_incomplete_basis(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """The warning counts the rows; only the column says which ones."""
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_floor', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a',
                    5, '2024-01-01', '2024-06-12', 950.00, 0.00, 950.00,
                    'long', 'fifo', true, 'USD'),
                   ('gain_whole', 'acct_brokerage', 'sec_2', 'sell_2', 'lot_b',
                    5, '2024-01-01', '2024-06-13', 950.00, 750.00, 200.00,
                    'long', 'fifo', false, 'USD')
            """  # test fixture insert, static SQL
        )

        wide = runner.invoke(app, ["investments", "gains", "--wide"])

        assert wide.exit_code == 0, wide.output
        assert wide.stdout.count("basis_incomplete") == 1

        narrow = runner.invoke(app, ["investments", "gains"])

        assert narrow.exit_code == 0, narrow.output
        assert "basis_incomplete" not in narrow.stdout

    @pytest.mark.unit
    def test_gains_text_names_its_columns_and_signs_the_gain(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """Requirements 1, 12, and 14: named columns, and one signed answer.

        Proceeds and basis are positive by construction, so they render
        unsigned; the gain is the figure whose direction is the point, so it
        carries its sign.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_signed', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a',
                    5, '2024-01-01', '2024-06-12', 1950.00, 1750.00, 200.00,
                    'long', 'fifo', false, 'USD')
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "gains", "--wide"])

        assert result.exit_code == 0, result.output
        assert "┃" in result.stdout
        for header in ("disposed", "security", "proceeds", "basis", "gain", "term"):
            assert header in result.stdout
        assert "1,950.00" in result.stdout
        assert "1,750.00" in result.stdout
        assert "+200.00" in result.stdout
        assert "proceeds=" not in result.stdout

    @pytest.mark.unit
    def test_holdings_help_does_not_promise_status_behind_wide(
        self, runner: CliRunner
    ) -> None:
        """Help naming the wrong home for a column is worse than silence.

        `status` moved into the default view when it stopped hiding behind
        `--wide`, but the help still promised the flag would add it — so it
        misdescribed both what prints by default and what the flag buys. This
        is the third help string in this branch invalidated by curating a
        column, so the false claim is pinned rather than just corrected.
        """
        result = runner.invoke(app, ["investments", "holdings", "--help"])

        assert result.exit_code == 0, result.output
        help_text = " ".join(result.stdout.split())
        assert "adds the ``status``" not in help_text
        assert "``status``" in help_text
        for wide_column in ("cost basis", "average cost"):
            assert wide_column in help_text

    @pytest.mark.unit
    def test_gains_default_view_keeps_the_currency_beside_the_gain(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A gain without its denomination is not a gain.

        Takes no ``wide_terminal`` on purpose: the column has to reach the
        curated default view, not merely the full projection. This command has
        no currency filter, so one unfiltered call can span accounts
        denominated differently, and `multi-currency.md` makes the row's own
        `currency_code` the canonical unit of its `proceeds`, `basis` and
        `gain`. Two rows reading `+200.00` are then not the same quantity.
        `investments list` and `investments holdings` already keep it.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_realized_gains
                (realized_gain_id, account_id, security_id, disposal_txn_id,
                 lot_id, quantity, acquisition_date, disposal_date, proceeds,
                 cost_basis, gain_loss, term, cost_basis_method,
                 basis_incomplete, currency_code)
            VALUES ('gain_ccy', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a',
                    5, '2024-01-01', '2024-06-12', 1950.00, 1750.00, 200.00,
                    'long', 'fifo', false, 'USD')
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "gains"])

        assert result.exit_code == 0, result.output
        assert "currency" in result.stdout
        assert "USD" in result.stdout


# ---------------------------------------------------------------------------
# Securities named by ticker; ids behind --wide; --wide at 80 columns
# ---------------------------------------------------------------------------


def _seed_one_position_everywhere(
    db: Database, *, ticker: str | None, exchange: str | None = None
) -> None:
    """One event, lot, gain, and holding, all on catalog security ``sec_1``."""
    SecuritiesRepo(db).upsert(
        security_id="sec_1",
        name="Apple Inc.",
        security_type="equity",
        ticker=ticker,
        exchange=exchange,
        actor="cli",
    )
    db.conn.execute(
        """
        INSERT INTO core.fct_investment_transactions
            (investment_transaction_id, account_id, security_id, trade_date,
             type, quantity, amount, currency_code)
        VALUES ('evt_1', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                10, -1000.00, 'USD')
        """  # test fixture insert, static SQL
    )
    db.conn.execute(
        """
        INSERT INTO core.fct_investment_lots
            (lot_id, account_id, security_id, acquisition_date,
             acquisition_type, original_quantity, remaining_quantity,
             cost_basis_total, cost_basis_remaining, cost_basis_method,
             currency_code, is_open, basis_incomplete)
        VALUES ('lot_1', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                10, 10, 1000.00, 1000.00, 'fifo', 'USD', true, false)
        """  # test fixture insert, static SQL
    )
    db.conn.execute(
        """
        INSERT INTO core.fct_realized_gains
            (realized_gain_id, account_id, security_id, disposal_txn_id,
             lot_id, quantity, acquisition_date, disposal_date, proceeds,
             cost_basis, gain_loss, term, cost_basis_method,
             basis_incomplete, currency_code)
        VALUES ('gain_1', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_0',
                5, '2024-01-01', '2024-06-12', 1950.00, 1750.00, 200.00,
                'long', 'fifo', false, 'USD')
        """  # test fixture insert, static SQL
    )
    db.conn.execute(
        """
        CREATE OR REPLACE VIEW core.dim_holdings AS
        SELECT 'acct_brokerage' AS account_id, 'sec_1' AS security_id,
               10::DECIMAL(28,10) AS quantity,
               1000.00::DECIMAL(18,2) AS cost_basis,
               100.00::DECIMAL(28,10) AS average_cost,
               'USD' AS currency_code,
               1200.00::DECIMAL(18,2) AS market_value,
               200.00::DECIMAL(18,2) AS unrealized_gain,
               DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
               0::INT AS days_since_observed, 'valued' AS valuation_status,
               'reconciled' AS reconciliation_status
        """  # test fixture view, literal test data only
    )


_TABLE_COMMANDS = [
    ["investments", "list"],
    ["investments", "holdings"],
    ["investments", "gains"],
    ["investments", "lots", "list"],
]


@pytest.mark.unit
@pytest.mark.parametrize("with_rows", [True, False])
def test_holdings_prints_the_employer_stock_warning(
    runner: CliRunner, db: Database, with_rows: bool
) -> None:
    """The warning shows beneath a table and when the list is empty, even with -q."""
    if with_rows:
        _seed_one_position_everywhere(db, ticker="AAPL")
    db.execute(
        """
        INSERT INTO app.securities (security_id, name, security_type, ticker)
        VALUES ('sec_acme', 'Acme Corp', 'equity', 'ACME')
        """
    )
    db.execute(
        """
        CREATE OR REPLACE VIEW core.dim_holdings_broker_positions AS
        SELECT 'acct_brokerage' AS account_id, 'sec_acme' AS security_id,
               0::DECIMAL(28,10) AS provider_reported_quantity,
               NULL::DECIMAL(28,10) AS vested_quantity
        """
    )
    result = runner.invoke(app, ["investments", "holdings", "-q"])
    assert result.exit_code == 0, result.output
    assert "ACME with 0 shares" in " ".join(result.output.split())


class TestSecuritiesNamedByTicker:
    """A reader recognises a holding by its ticker, not by a minted catalog id."""

    @pytest.mark.unit
    @pytest.mark.parametrize("args", _TABLE_COMMANDS)
    def test_default_view_names_the_ticker_and_wide_adds_the_id(
        self,
        runner: CliRunner,
        db: Database,
        wide_terminal: None,
        args: list[str],
    ) -> None:
        _seed_one_position_everywhere(db, ticker="AAPL")

        narrow = runner.invoke(app, args)

        assert narrow.exit_code == 0, narrow.output
        assert "AAPL" in narrow.stdout
        assert "sec_1" not in narrow.stdout
        assert "security id" not in narrow.stdout

        wide = runner.invoke(app, [*args, "--wide"])

        assert wide.exit_code == 0, wide.output
        assert "AAPL" in wide.stdout
        assert "security id" in wide.stdout
        assert "sec_1" in wide.stdout

    @pytest.mark.unit
    @pytest.mark.parametrize("args", _TABLE_COMMANDS)
    def test_json_rows_carry_the_id_beside_the_ticker_and_name(
        self, runner: CliRunner, db: Database, args: list[str]
    ) -> None:
        _seed_one_position_everywhere(db, ticker="AAPL")

        result = runner.invoke(app, [*args, "--output", "json"])

        assert result.exit_code == 0, result.output
        (row,) = json.loads(result.stdout)["data"]["rows"]
        assert row["security_id"] == "sec_1"
        assert row["ticker"] == "AAPL"
        assert row["security_name"] == "Apple Inc."

    @pytest.mark.unit
    def test_a_security_with_no_ticker_is_named_by_its_catalog_name(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """A bond or private holding has no ticker; the id is not the fallback."""
        _seed_one_position_everywhere(db, ticker=None)

        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        assert "Apple Inc." in result.stdout
        assert "sec_1" not in result.stdout

    @pytest.mark.unit
    @pytest.mark.parametrize("args", _TABLE_COMMANDS)
    def test_a_ticker_two_securities_share_is_labelled_with_its_exchange(
        self,
        runner: CliRunner,
        db: Database,
        wide_terminal: None,
        args: list[str],
    ) -> None:
        """Tickers are not unique; `exchange` is the documented disambiguator.

        The label takes the ``TICKER.EXCHANGE`` form the security resolver
        accepts back, so a reader can pass it to ``investments securities set``
        — and the twin that is not in this table still makes the cell
        unambiguous, because sharing is decided against the catalog.
        """
        _seed_one_position_everywhere(db, ticker="UMAX", exchange="AX")
        SecuritiesRepo(db).upsert(
            security_id="sec_2",
            name="UMAX NZ",
            security_type="equity",
            ticker="UMAX",
            exchange="NZ",
            actor="cli",
        )

        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert "UMAX.AX" in result.stdout
        assert "sec_1" not in result.stdout

        as_json = runner.invoke(app, [*args, "--output", "json"])

        assert as_json.exit_code == 0, as_json.output
        (row,) = json.loads(as_json.stdout)["data"]["rows"]
        assert row["ticker"] == "UMAX"
        assert row["exchange"] == "AX"
        assert row["ticker_shared"] is True

    @pytest.mark.unit
    def test_a_shared_ticker_without_an_exchange_falls_back_to_the_id(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """With no exchange to tell twins apart, the unique id is the label."""
        _seed_one_position_everywhere(db, ticker="UMAX")
        SecuritiesRepo(db).upsert(
            security_id="sec_2",
            name="UMAX twin",
            security_type="equity",
            ticker="UMAX",
            actor="cli",
        )

        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        assert "sec_1" in result.stdout

    @pytest.mark.unit
    def test_an_unshared_ticker_is_not_suffixed_by_its_exchange(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        _seed_one_position_everywhere(db, ticker="AAPL", exchange="NASDAQ")

        result = runner.invoke(app, ["investments", "holdings"])

        assert result.exit_code == 0, result.output
        assert "AAPL" in result.stdout
        assert "AAPL.NASDAQ" not in result.stdout


class TestWideAtEightyColumns:
    """`--wide` at 80 columns sheds extras, keeps the answer, and says what went."""

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("columns", "kept", "omitted"),
        [
            # The default set alone is 76 wide here, so 80 holds no extra.
            (80, (), "security id, cost basis, avg cost, as of"),
            # Cost basis is the extra kept longest; the id goes first.
            (100, ("cost basis",), "security id, avg cost, as of"),
        ],
    )
    def test_holdings_wide_omits_the_extras_it_cannot_fit_and_names_them(
        self,
        runner: CliRunner,
        db: Database,
        monkeypatch: pytest.MonkeyPatch,
        columns: int,
        kept: tuple[str, ...],
        omitted: str,
    ) -> None:
        """All ten columns squeezed into 80 crushed text and cut numbers short.

        The default set is the answer, so it stays whole, and the extras go
        last-first until the table fits the terminal.
        """
        monkeypatch.setenv("COLUMNS", str(columns))
        _seed_one_position_everywhere(db, ticker="AAPL")

        result = runner.invoke(app, ["investments", "holdings", "--wide"])

        assert result.exit_code == 0, result.output
        table = [li for li in result.stdout.splitlines() if li[:1] in "┏┃┡│└"]
        assert max(len(li) for li in table) <= columns
        header = next(li for li in table if li.startswith("┃"))
        for figure in ("AAPL", "1,200.00", "+200.00", "valued", "USD"):
            assert figure in result.stdout
        for extra in ("security id", "cost basis", "avg cost", "as of"):
            assert (extra in header) == (extra in kept)
        shown = 6 + len(kept)
        assert (
            f"{shown} of 10 columns fit — {omitted} omitted; widen the terminal "
            "or use --output json"
        ) in result.stdout
        # `--wide` is already in force, so the frame must not offer it.
        assert "--wide for all" not in result.stdout


# ---------------------------------------------------------------------------
# investments lots list
# ---------------------------------------------------------------------------


def _unreconciled_holdings_view(db: Database, *, status: str = "unreconciled") -> None:
    """One valued position whose account's ledger arrives from two sources."""
    db.conn.execute(
        f"""
        CREATE OR REPLACE VIEW core.dim_holdings AS
        SELECT 'acct_brokerage' AS account_id, 'sec_2' AS security_id,
               20::DECIMAL(28,10) AS quantity,
               2000.00::DECIMAL(18,2) AS cost_basis,
               100.00::DECIMAL(28,10) AS average_cost,
               'USD' AS currency_code,
               2400.00::DECIMAL(18,2) AS market_value,
               400.00::DECIMAL(18,2) AS unrealized_gain,
               DATE '2026-07-15' AS price_date, 'plaid' AS price_source,
               0::INT AS days_since_observed,
               'valued' AS valuation_status,
               '{status}' AS reconciliation_status
        """  # test fixture view, literal test data only
    )


def _unreconciled_gain(db: Database) -> None:
    db.conn.execute(
        """
        INSERT INTO core.fct_realized_gains
            (realized_gain_id, account_id, security_id, disposal_txn_id,
             lot_id, quantity, acquisition_date, disposal_date, proceeds,
             cost_basis, gain_loss, term, cost_basis_method,
             basis_incomplete, reconciliation_status, currency_code)
        VALUES ('gain_1', 'acct_brokerage', 'sec_1', 'sell_1', 'lot_a', 5,
                '2024-01-01', '2024-06-12', 950.00, 750.00, 200.00, 'long',
                'fifo', false, 'unreconciled', 'USD')
        """  # test fixture insert, static SQL
    )


class TestLotsList:
    """Tests for `investments lots list`."""

    @pytest.mark.unit
    def test_lots_list_open_only_by_default(
        self, runner: CliRunner, db: Database
    ) -> None:
        db.conn.executemany(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open)
            VALUES (?, 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    ?, ?, ?, ?, 'fifo', 'USD', ?)
            """,  # test fixture insert, static SQL
            [
                [
                    "lot_open",
                    Decimal("10"),
                    Decimal("10"),
                    Decimal("1500.00"),
                    Decimal("1500.00"),
                    True,
                ],
                [
                    "lot_closed",
                    Decimal("5"),
                    Decimal("0"),
                    Decimal("750.00"),
                    Decimal("0.00"),
                    False,
                ],
            ],
        )
        open_result = runner.invoke(
            app, ["investments", "lots", "list", "--output", "json"]
        )
        assert open_result.exit_code == 0, open_result.output
        open_data = json.loads(open_result.stdout)
        assert [r["lot_id"] for r in open_data["data"]["rows"]] == ["lot_open"]

        all_result = runner.invoke(
            app, ["investments", "lots", "list", "--all", "--output", "json"]
        )
        assert all_result.exit_code == 0, all_result.output
        all_data = json.loads(all_result.stdout)
        assert {r["lot_id"] for r in all_data["data"]["rows"]} == {
            "lot_open",
            "lot_closed",
        }

    @pytest.mark.unit
    def test_lots_json_degrades_on_an_unreconciled_lot(
        self, runner: CliRunner, db: Database
    ) -> None:
        """The lots read carries the same machine-readable state holdings does.

        A caller scripting the CLI is as entitled to branch on "these lots
        double-count" as an agent driving MCP — both surfaces read one service.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 reconciliation_status, currency_code, is_open)
            VALUES ('lot_open', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, 10, 1500.00, 1500.00, 'fifo', 'unreconciled', 'USD', true)
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "lots", "list", "--output", "json"])

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["degraded"] is True
        assert payload["summary"]["degraded_reason"].startswith(
            "investment_source_overlap:"
        )

    @pytest.mark.unit
    def test_lots_json_reports_basis_incomplete_warning(
        self, runner: CliRunner, db: Database
    ) -> None:
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_incomplete', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'transfer_in', 10, 10, 0.00, 0.00, 'fifo', 'USD', true, true)
            """  # test fixture insert, static SQL
        )
        result = runner.invoke(app, ["investments", "lots", "list", "--output", "json"])
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert data["data"]["rows"][0]["basis_incomplete"] is True
        assert data["data"]["warnings"]

    @pytest.mark.unit
    def test_lots_list_text_flags_basis_incomplete_row(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_incomplete', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'transfer_in', 10, 10, 0.00, 0.00, 'fifo', 'USD', true, true)
            """  # test fixture insert, static SQL
        )
        result = runner.invoke(app, ["investments", "lots", "list", "--wide"])
        assert result.exit_code == 0, result.output
        assert "basis_incomplete" in result.stdout
        assert "incomplete" in result.stdout

    @pytest.mark.unit
    def test_lots_list_default_view_marks_an_incomplete_basis_under_quiet(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A basis known to be wrong may not print as though it were right.

        The marker qualifies the `basis` cell rather than commenting on the
        run, so it belongs to the answer. Behind `--wide` it had one substitute
        — a warning line — and `render_note` puts that on stderr where `-q`
        drops it, so `-q` output showed a conservative basis with nothing
        saying it is a floor rather than a figure.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_quiet', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'transfer_in', 10, 10, 0.00, 0.00, 'fifo', 'USD', true, true)
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "lots", "list", "-q"])

        assert result.exit_code == 0, result.output
        assert "basis_incomplete" in result.stdout
        # The warning is the suppressed half — that is the point of `-q`.
        assert "incomplete" not in result.stderr

    @pytest.mark.unit
    def test_lots_list_discloses_an_unreconciled_lot_even_under_quiet(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """Double-counted lots may not print as though they were right.

        `-q` drops status lines, not disclosures about the figures — the rule
        `investments gains` follows for an incomplete basis. The row carries the
        `reconciliation` marker and the warning survives beneath it.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 reconciliation_status, currency_code, is_open, basis_incomplete)
            VALUES ('lot_overlap', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'buy', 10, 10, 1500.00, 1500.00, 'fifo', 'unreconciled', 'USD',
                    true, true)
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "lots", "list", "-q"])

        assert result.exit_code == 0, result.output
        assert "reconciliation" in result.stdout
        assert "unreconciled" in result.stdout
        assert "investment_source_overlap" in result.stdout
        # The basis-incomplete warning stays suppressed — it has the per-row
        # marker to fall back on, which is why `-q` may drop it.
        assert "incomplete cost basis" not in result.stderr

    @pytest.mark.unit
    def test_lots_pages_its_quiet_overlap_disclosure_with_the_rows(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A page contains the source-overlap warning before the reader exits it."""
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 reconciliation_status, currency_code, is_open, basis_incomplete)
            VALUES ('lot_paged', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'buy', 10, 10, 1500.00, 1500.00, 'fifo', 'unreconciled', 'USD',
                    true, false)
            """  # test fixture insert, static SQL
        )
        monkeypatch.setattr(
            "moneybin.cli.commands.investments.lots.get_terminal_policy",
            _pager_policy,
        )
        paged: list[str] = []
        monkeypatch.setattr(pager, "page_text", _capture_page(paged))

        result = runner.invoke(app, ["investments", "lots", "list", "-q"])

        assert result.exit_code == 0, result.output
        assert len(paged) == 1
        assert "basis" in paged[0]
        assert "Choose one source for the account" in " ".join(paged[0].split())
        assert "Choose one source for the account" not in result.stderr

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("args", "service_method", "expected"),
        [
            (["investments", "gains", "-q"], "gains", "Realized gains"),
            (["investments", "lots", "list", "-q"], "lots", "Tax lots"),
        ],
    )
    def test_empty_warning_results_keep_the_disclosure_under_quiet(
        self,
        runner: CliRunner,
        db: Database,
        monkeypatch: pytest.MonkeyPatch,
        args: list[str],
        service_method: str,
        expected: str,
    ) -> None:
        """Quiet can hide chatter, but never a source-overlap qualification."""
        monkeypatch.setattr(
            f"moneybin.cli.commands.investments.{'lots.' if service_method == 'lots' else ''}InvestmentService.{service_method}",
            _empty_warning_result,
        )

        result = runner.invoke(app, args)

        assert result.exit_code == 0, result.output
        assert expected in result.stdout
        assert "investment_source_overlap" in result.stdout

    @pytest.mark.unit
    def test_lots_list_reaches_the_currency_through_wide(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """The one curated table whose default view cannot afford `currency`.

        Its three siblings keep the column, since none of the four takes a
        currency filter and `multi-currency.md` makes the row's own
        `currency_code` the canonical unit of its amount. Six columns already
        spend this table's 80-column budget, though: measured at 80 with
        production-width ids, the default already folds the lot id by a
        character and breaks `⚠️ basis_incomplete` across lines, and a seventh
        column folds `security` too and takes the marker to three lines. So it
        is declared rather than omitted, and `--wide` is the escape; both
        halves are pinned here, because a column left undeclared has no escape
        at all.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_ccy', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, 10, 1500.00, 1500.00, 'fifo', 'USD', true, false)
            """  # test fixture insert, static SQL
        )

        wide = runner.invoke(app, ["investments", "lots", "list", "--wide"])

        assert wide.exit_code == 0, wide.output
        assert "currency" in wide.stdout
        assert "USD" in wide.stdout

        narrow = runner.invoke(app, ["investments", "lots", "list"])

        assert narrow.exit_code == 0, narrow.output
        assert "currency" not in narrow.stdout

    @pytest.mark.unit
    def test_lots_list_wide_shows_state_and_the_help_text_says_so(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """`--wide` is every declared column, not a second curated set.

        `column_view` projects the whole declaration whenever `wide` is set and
        ignores `default` entirely, so `--wide` without `--all` restores
        `state` as well as the currency and the method — reading `open` on
        every row, since `--open` is still in force. That is the honest
        meaning of the flag and the disclosure line already implies it by
        counting three hidden columns rather than two; what was wrong was the
        `--help` text promising only two of them. The behaviour and the
        sentence describing it are pinned together, because this branch has
        now invalidated four help strings by curating a column and the
        sentence is the half nothing else checks.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_wide', 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, 10, 1500.00, 1500.00, 'fifo', 'USD', true, false)
            """  # test fixture insert, static SQL
        )

        wide = runner.invoke(app, ["investments", "lots", "list", "--wide"])

        assert wide.exit_code == 0, wide.output
        assert "state" in wide.stdout
        assert "open" in wide.stdout

        help_text = runner.invoke(app, ["investments", "lots", "list", "--help"]).stdout
        normalized = " ".join(help_text.split())
        assert "adds the currency and the cost-basis method" not in normalized, (
            "the help text promises two columns behind --wide while the flag "
            "restores three; a curated view must describe itself correctly"
        )

    @pytest.mark.unit
    def test_lots_list_all_says_which_lots_are_closed(
        self, runner: CliRunner, db: Database
    ) -> None:
        """`--all` asks for mixed history, so the row has to say which it is.

        The state is strictly derivable — `core.fct_investment_lots` defines
        `is_open` as `remaining_quantity > 0` — but that rule appears neither
        on screen nor in `--help`, so without the column a reader infers a
        lifecycle state from a numeric cell via a rule nothing shows them. The
        column earns its slot exactly when the result can contain both kinds,
        so `--open` (the default) does not pay for it.
        """
        db.conn.executemany(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES (?, 'acct_brokerage', 'sec_1', '2024-01-15', 'buy',
                    10, ?, 1500.00, ?, 'fifo', 'USD', ?, false)
            """,  # test fixture insert, static SQL
            [
                ["lot_still_open", Decimal("10"), Decimal("1500.00"), True],
                ["lot_sold_off", Decimal("0"), Decimal("0.00"), False],
            ],
        )

        every = runner.invoke(app, ["investments", "lots", "list", "--all"])

        assert every.exit_code == 0, every.output
        assert "state" in every.stdout
        assert "closed" in every.stdout

        open_only = runner.invoke(app, ["investments", "lots", "list"])

        assert open_only.exit_code == 0, open_only.output
        assert "state" not in open_only.stdout

    @pytest.mark.unit
    def test_lots_list_names_its_columns_instead_of_its_fields(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """Requirement 1: `key=value` at a reader is a table spelled badly.

        The row read `acq=2024-01-15 remaining=10 basis_remaining=0.00
        method=fifo`, which repeats a field name on every line and leaves the
        values unalignable. The header carries each name once instead.
        """
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 acquisition_type, original_quantity, remaining_quantity,
                 cost_basis_total, cost_basis_remaining, cost_basis_method,
                 currency_code, is_open, basis_incomplete)
            VALUES ('lot_named', 'acct_brokerage', 'sec_1', '2024-01-15',
                    'buy', 10, 10, 1234.50, 1234.50, 'fifo', 'USD', true, false)
            """  # test fixture insert, static SQL
        )

        result = runner.invoke(app, ["investments", "lots", "list", "--wide"])

        assert result.exit_code == 0, result.output
        assert "┃" in result.stdout
        for header in ("lot", "security", "acquired", "remaining", "method", "state"):
            assert header in result.stdout
        assert "remaining=" not in result.stdout
        # Requirement 11: the basis is an amount, so it is separated.
        assert "1,234.50" in result.stdout


# ---------------------------------------------------------------------------
# investments lots select / --clear
# ---------------------------------------------------------------------------


def _elect_cost_basis_method(db: Database, method: str) -> None:
    """Elect ``method`` on ``sec_1``, the security the lot fixtures reference.

    Bypasses the CLI ``_add_security`` helper above deliberately: that path mints
    a random id, and the lot/disposal fixtures here reference ``sec_1`` by name.
    """
    SecuritiesRepo(db).upsert(
        security_id="sec_1",
        name="Apple Inc.",
        security_type="equity",
        ticker="AAPL",
        cost_basis_method=method,
        actor="cli",
    )


def _seed_single_lot_disposal(db: Database, method: str) -> None:
    """Elect ``method`` on ``sec_1``, then seed a −5 sell against one 5-unit lot.

    ``investments lots select`` refuses a selection the resolved method would
    discard, so a fixture that only writes ``core.*`` rows has to state the
    election the write depends on.
    """
    _elect_cost_basis_method(db, method)
    db.conn.execute(
        """
        INSERT INTO core.fct_investment_transactions
            (investment_transaction_id, account_id, security_id, trade_date,
             type, quantity)
        VALUES ('sell_1', 'acct_brokerage', 'sec_1', '2024-06-15', 'sell', -5)
        """  # test fixture insert, static SQL
    )
    db.conn.execute(
        """
        INSERT INTO core.fct_investment_lots
            (lot_id, account_id, security_id, acquisition_date,
             original_quantity, remaining_quantity)
        VALUES ('lot_a', 'acct_brokerage', 'sec_1', '2024-01-10', 5, 5)
        """  # test fixture insert, static SQL
    )


class TestLotsSelect:
    """Tests for `investments lots select` (set + --clear)."""

    @pytest.mark.unit
    def test_select_sets_and_clear_removes(
        self, runner: CliRunner, db: Database
    ) -> None:
        _elect_cost_basis_method(db, "specific")
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity)
            VALUES ('sell_1', 'acct_brokerage', 'sec_1', '2024-06-15', 'sell', -10)
            """  # test fixture insert, static SQL
        )
        db.conn.executemany(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 original_quantity, remaining_quantity)
            VALUES (?, 'acct_brokerage', 'sec_1', '2024-01-10', ?, ?)
            """,  # test fixture insert, static SQL
            [
                ["lot_a", Decimal("6"), Decimal("6")],
                ["lot_b", Decimal("6"), Decimal("6")],
            ],
        )

        select_result = runner.invoke(
            app,
            [
                "investments",
                "lots",
                "select",
                "sell_1",
                "--lot",
                "lot_a:5",
                "--lot",
                "lot_b:5",
            ],
        )
        assert select_result.exit_code == 0, select_result.output

        rows = db.conn.execute(
            """
            SELECT lot_id, quantity FROM app.lot_selections
             WHERE investment_transaction_id = ?
             ORDER BY lot_id
            """,  # test read, static SQL
            ["sell_1"],
        ).fetchall()
        assert [(r[0], r[1]) for r in rows] == [
            ("lot_a", Decimal("5")),
            ("lot_b", Decimal("5")),
        ]

        clear_result = runner.invoke(
            app, ["investments", "lots", "select", "sell_1", "--clear"]
        )
        assert clear_result.exit_code == 0, clear_result.output

        remaining = db.conn.execute(
            """
            SELECT COUNT(*) FROM app.lot_selections
             WHERE investment_transaction_id = ?
            """,  # test read, static SQL
            ["sell_1"],
        ).fetchone()
        assert remaining is not None
        assert remaining[0] == 0

    @staticmethod
    def _seed_unreconciled_disposal(db: Database) -> None:
        _elect_cost_basis_method(db, "specific")
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_transactions
                (investment_transaction_id, account_id, security_id, trade_date,
                 type, quantity, reconciliation_status)
            VALUES ('sell_1', 'acct_brokerage', 'sec_1', '2024-06-15', 'sell', -10,
                    'unreconciled')
            """  # test fixture insert, static SQL
        )
        db.conn.execute(
            """
            INSERT INTO core.fct_investment_lots
                (lot_id, account_id, security_id, acquisition_date,
                 original_quantity, remaining_quantity)
            VALUES ('lot_a', 'acct_brokerage', 'sec_1', '2024-01-10', 6, 6)
            """  # test fixture insert, static SQL
        )

    @pytest.mark.unit
    def test_select_in_an_unreconciled_account_warns_under_quiet(
        self, runner: CliRunner, db: Database
    ) -> None:
        """The warning is a trust statement about the selection, so `-q` keeps it."""
        self._seed_unreconciled_disposal(db)

        result = runner.invoke(
            app, ["investments", "lots", "select", "sell_1", "--lot", "lot_a:5", "-q"]
        )

        assert result.exit_code == 0, result.output
        assert "Lot selection saved" in result.stdout
        assert "investment_source_overlap:" in result.stderr

    @pytest.mark.unit
    def test_select_json_in_an_unreconciled_account_degrades(
        self, runner: CliRunner, db: Database
    ) -> None:
        self._seed_unreconciled_disposal(db)

        result = runner.invoke(
            app,
            [
                "investments",
                "lots",
                "select",
                "sell_1",
                "--lot",
                "lot_a:5",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["summary"]["degraded"] is True
        assert payload["summary"]["degraded_reason"].startswith(
            "investment_source_overlap:"
        )

    @pytest.mark.unit
    def test_select_json_reports_high_sensitivity_and_selections(
        self, runner: CliRunner, db: Database
    ) -> None:
        # Must match the investments_lots_select MCP tool's tier: selected
        # quantities carry TXN_AMOUNT (HIGH) — a hardcoded "low" here would
        # break the redaction-contract parity cli.md requires.
        _seed_single_lot_disposal(db, "specific")
        result = runner.invoke(
            app,
            [
                "investments",
                "lots",
                "select",
                "sell_1",
                "--lot",
                "lot_a:5",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)
        assert data["summary"]["sensitivity"] == "high"
        assert data["data"]["disposal_txn_id"] == "sell_1"
        assert data["data"]["selections"] == [{"lot_id": "lot_a", "quantity": 5.0}]

    @pytest.mark.unit
    def test_select_under_a_non_specific_method_exits_1_and_writes_nothing(
        self, runner: CliRunner, db: Database
    ) -> None:
        _seed_single_lot_disposal(db, "fifo")
        result = runner.invoke(
            app, ["investments", "lots", "select", "sell_1", "--lot", "lot_a:5"]
        )
        assert result.exit_code == 1, result.output
        assert "specific" in result.stderr
        count = db.conn.execute(
            "SELECT COUNT(*) FROM app.lot_selections "
            "WHERE investment_transaction_id = 'sell_1'"  # test read, static SQL
        ).fetchone()
        assert count is not None
        assert count[0] == 0

    @pytest.mark.unit
    def test_specific_method_recovery_quotes_literal_id_and_keeps_explicit_profile(
        self, runner: CliRunner, db: Database
    ) -> None:
        from moneybin.cli.commands.investments.lots import app as lots_app
        from moneybin.cli.utils import set_quiet_flag, stash_cli_flags

        _seed_single_lot_disposal(db, "fifo")
        security_id = "synthetic security;$(literal)"
        for table in (
            "app.securities",
            "core.fct_investment_transactions",
            "core.fct_investment_lots",
        ):
            db.conn.execute(
                f"UPDATE {table} SET security_id = ? WHERE security_id = 'sec_1'",  # noqa: S608  # fixed test table allowlist
                [security_id],
            )

        profile = "synthetic profile with a deliberately long display name;$(literal)"
        stash_cli_flags(profile, False)
        set_quiet_flag(True)
        try:
            result = runner.invoke(lots_app, ["select", "sell_1", "--lot", "lot_a:5"])
            json_result = runner.invoke(
                lots_app, ["select", "sell_1", "--lot", "lot_a:5", "--output", "json"]
            )
        finally:
            stash_cli_flags(None, False)

        assert result.exit_code == 1, result.output
        assert result.stdout == ""
        commands = [
            line.strip()
            for line in result.stderr.splitlines()
            if line.strip().startswith("moneybin ")
        ]
        assert len(commands) == 1, result.stderr
        assert shlex.split(commands[0]) == [
            "moneybin",
            "--profile",
            profile,
            "investments",
            "securities",
            "set",
            security_id,
            "--method",
            "specific",
        ]
        assert "Elect specific identification before retrying the selection" in (
            " ".join(result.stderr.split())
        )
        assert "replays under 'fifo' cost basis" in result.output
        assert json_result.exit_code == 1, json_result.output
        error = json.loads(json_result.stdout)["error"]
        assert error["code"] == "investment_method_not_specific"
        assert (
            "moneybin investments securities set 'synthetic security;$(literal)' "
            "--method specific"
        ) in error["hint"]
        assert "--profile" not in error["hint"]
        count = db.conn.execute("SELECT COUNT(*) FROM app.lot_selections").fetchone()
        assert count is not None and count[0] == 0

    @pytest.mark.unit
    def test_select_and_clear_mutually_exclusive_exits_2(
        self, runner: CliRunner, db: Database
    ) -> None:
        result = runner.invoke(
            app,
            [
                "investments",
                "lots",
                "select",
                "sell_1",
                "--lot",
                "lot_a:5",
                "--clear",
            ],
        )
        assert result.exit_code == 2

    @pytest.mark.unit
    def test_select_requires_lot_or_clear_exits_2(
        self, runner: CliRunner, db: Database
    ) -> None:
        result = runner.invoke(app, ["investments", "lots", "select", "sell_1"])
        assert result.exit_code == 2


# ---------------------------------------------------------------------------
# investments securities list / set
# ---------------------------------------------------------------------------


class TestSecuritiesListAndSet:
    """Tests for `investments securities list` and `securities set`."""

    @pytest.mark.unit
    def test_list_json_returns_added_security(
        self, runner: CliRunner, db: Database
    ) -> None:
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        result = runner.invoke(
            app, ["investments", "securities", "list", "--output", "json"]
        )
        assert result.exit_code == 0, result.output
        rows = json.loads(result.stdout)["data"]["rows"]
        assert len(rows) == 1
        assert rows[0]["ticker"] == "AAPL"

    @pytest.mark.unit
    def test_list_text_names_its_columns(
        self, runner: CliRunner, db: Database, wide_terminal: None
    ) -> None:
        """Requirement 1: four padded values are a table, so render one."""
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")

        result = runner.invoke(app, ["investments", "securities", "list"])

        assert result.exit_code == 0, result.output
        assert "┃" in result.stdout
        for header in ("security", "ticker", "name", "type"):
            assert header in result.stdout
        assert "AAPL" in result.stdout
        assert "Apple Inc." in result.stdout

    @pytest.mark.unit
    def test_list_empty_names_the_catalog_scope(
        self, runner: CliRunner, db: Database
    ) -> None:
        """No catalog rows is a result, rather than a silent successful command."""
        result = runner.invoke(app, ["investments", "securities", "list"])

        assert result.exit_code == 0, result.output
        assert "Securities" in result.stdout
        assert "No securities found in the catalog." in result.stdout

    @pytest.mark.unit
    def test_list_offers_no_pager_for_a_finite_human_result(
        self, runner: CliRunner, db: Database
    ) -> None:
        """A long catalog can use the common terminal paging policy."""
        result = runner.invoke(app, ["investments", "securities", "list", "--help"])

        assert result.exit_code == 0, result.output
        assert "--no-pager" in result.stdout

    @pytest.mark.unit
    def test_list_pages_normally_and_no_pager_prints_the_same_answer(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The leaf forwards both the normal pager and the explicit bypass."""
        _add_security(runner, name="Apple Inc.", type_="equity", ticker="AAPL")
        monkeypatch.setattr(
            "moneybin.cli.commands.investments.securities.get_terminal_policy",
            _pager_policy,
        )
        paged: list[str] = []
        monkeypatch.setattr(pager, "page_text", _capture_page(paged))

        normal = runner.invoke(app, ["investments", "securities", "list"])
        bypass = runner.invoke(app, ["investments", "securities", "list", "--no-pager"])

        assert normal.exit_code == 0, normal.output
        assert bypass.exit_code == 0, bypass.output
        assert len(paged) == 1
        paged_answer = paged[0].removesuffix("\n\nq return to shell\n").strip()
        assert bypass.stdout.strip() == paged_answer

    @pytest.mark.unit
    def test_set_method_preserves_other_fields(
        self, runner: CliRunner, db: Database
    ) -> None:
        security_id = _add_security(
            runner,
            name="Vanguard Total Stock Market",
            type_="mutual_fund",
            ticker="VTSAX",
        )

        set_result = runner.invoke(
            app,
            ["investments", "securities", "set", security_id, "--method", "average"],
        )
        assert set_result.exit_code == 0, set_result.output

        row = db.conn.execute(
            """
            SELECT name, ticker, cost_basis_method FROM app.securities
             WHERE security_id = ?
            """,  # test read, static SQL
            [security_id],
        ).fetchone()
        assert row == ("Vanguard Total Stock Market", "VTSAX", "average")

    @pytest.mark.unit
    def test_set_json_output_reports_record_id_class(
        self, runner: CliRunner, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # Same typed-payload requirement as investments_add: the success
        # payload must route through InvestmentSecuritySetPayload, not a bare
        # dict, so the privacy audit trail records the real data class.
        security_id = _add_security(
            runner, name="Apple Inc.", type_="equity", ticker="AAPL"
        )
        captured: dict[str, object] = {}
        monkeypatch.setattr("moneybin.cli.output.write_privacy_event", captured.update)
        result = runner.invoke(
            app,
            [
                "investments",
                "securities",
                "set",
                security_id,
                "--method",
                "fifo",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 0, result.output
        assert captured["classes_returned"] == ["record_id"]

    @pytest.mark.unit
    def test_set_no_fields_exits_2(self, runner: CliRunner, db: Database) -> None:
        result = runner.invoke(app, ["investments", "securities", "set", "sec_x"])
        assert result.exit_code == 2

    @pytest.mark.unit
    def test_set_unknown_security_exits_1(
        self, runner: CliRunner, db: Database
    ) -> None:
        result = runner.invoke(
            app,
            [
                "investments",
                "securities",
                "set",
                "does-not-exist",
                "--method",
                "fifo",
            ],
        )
        assert result.exit_code == 1
        assert "Traceback" not in result.stderr

    @pytest.mark.unit
    def test_add_invalid_cost_basis_method_exits_1_cleanly(
        self, runner: CliRunner, db: Database
    ) -> None:
        # Must surface as a clean UserError, not a raw duckdb.ConstraintException
        # traceback — the whole point of the upsert_security hard-validation fix.
        result = runner.invoke(
            app,
            [
                "investments",
                "securities",
                "add",
                "--name",
                "Apple Inc.",
                "--type",
                "equity",
                "--method",
                "lifo",
            ],
        )
        assert result.exit_code == 1
        assert "Traceback" not in result.stderr
        assert "lifo" in result.stderr

    @pytest.mark.unit
    def test_add_invalid_security_type_exits_1_cleanly(
        self, runner: CliRunner, db: Database
    ) -> None:
        result = runner.invoke(
            app,
            [
                "investments",
                "securities",
                "add",
                "--name",
                "Apple Inc.",
                "--type",
                "stock",
            ],
        )
        assert result.exit_code == 1
        assert "Traceback" not in result.stderr
        assert "stock" in result.stderr

    @pytest.mark.unit
    def test_set_invalid_cost_basis_method_exits_1_cleanly(
        self, runner: CliRunner, db: Database
    ) -> None:
        security_id = _add_security(runner, name="Apple Inc.", type_="equity")
        result = runner.invoke(
            app,
            ["investments", "securities", "set", security_id, "--method", "lifo"],
        )
        assert result.exit_code == 1
        assert "Traceback" not in result.stderr
        assert "lifo" in result.stderr
