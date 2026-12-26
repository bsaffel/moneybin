"""Tests for the tabular import service layer."""

import datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _pytest.logging import LogCaptureFixture
from pytest_mock import MockerFixture

from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    _detect_file_type,  # type: ignore[reportPrivateUsage]  # testing private function
)
from tests.import_helpers import import_answering_gate
from tests.moneybin.db_helpers import create_core_tables, link_dim_accounts

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_FIXTURES = Path(__file__).parents[2] / "fixtures" / "tabular"
_STANDARD_CSV = _FIXTURES / "standard.csv"  # high-confidence (Date,Description,Amount)
_CHASE_CSV = _FIXTURES / "chase_credit.csv"  # high-confidence known format
_CITI_CSV = (
    _FIXTURES / "citi_credit.csv"
)  # split debit/credit (Status,Date,Description,Debit,Credit,Member Name)
_TILLER_CSV = _FIXTURES / "tiller.csv"  # headers match the built-in `tiller` format


@pytest.mark.parametrize("legacy", [False, True])
def test_reviewed_worksheet_roundtrip_applies_exact_data(
    db: Database, tmp_path: Path, legacy: bool
) -> None:
    import json

    import openpyxl

    from moneybin.services.import_service import ImportService, ReviewedTabularPlan

    path = tmp_path / "workbook.xlsx"
    book = openpyxl.Workbook()
    first = book.active
    assert first is not None
    first.title = "Default"
    second = book.create_sheet("Selected worksheet")
    for sheet, description in [(first, "Default row"), (second, "Selected row")]:
        sheet.append(["Date", "Amount", "Description"])
        sheet.append(["2026-01-01", "-2", description])
    book.save(path)
    source = path.read_bytes()
    service = ImportService(db)
    prepared = service.prepare_tabular_import(
        path,
        ImportRequest(
            sheet=None if legacy else "Selected worksheet",
            confirm=True,
            new_account="test",
            account_bindings={"test": "new"},
        ),
        source_bytes=source,
    )
    assert prepared.confirmation is None
    assert prepared.plan is not None
    encoded = json.loads(json.dumps(prepared.plan.to_dict()))
    if legacy:
        # Old staged MCP previews had no explicit worksheet input: replaying
        # their identical bytes retains the deterministic default selection.
        encoded.pop("sheet", None)
    else:
        assert encoded.get("sheet") == "Selected worksheet"
    plan = ReviewedTabularPlan.from_dict(encoded)
    result = service.import_file(
        path,
        ImportRequest(
            new_account="test", account_bindings={"test": "new"}, save_format=False
        ),
        source_bytes=source,
        reviewed_plan=plan,
        refresh=False,
    )
    assert result.rows_loaded == 1
    assert db.conn.execute(
        "SELECT description FROM raw.tabular_transactions"
    ).fetchall() == [("Default row" if legacy else "Selected row",)]


@pytest.mark.parametrize("sign", [None, "negative_is_income"])
def test_prepare_tabular_import_is_read_only_and_retains_exact_decision(
    db: Database, tmp_path: Path, mocker: MockerFixture, sign: str | None
) -> None:
    from moneybin.repositories.import_log_repo import ImportLogRepo
    from moneybin.services.account_resolver import AccountResolver
    from moneybin.services.import_service import ImportService

    path = tmp_path / "geography.csv"
    path.write_text(
        "Date,Transaction Credit,Description,State\n2026-01-01,-2,Example,WA\n"
    )
    service = ImportService(db)
    mocker.patch(
        "moneybin.repositories.base.BaseRepo._transaction",
        side_effect=AssertionError("repository write during preparation"),
    )
    mocker.patch.object(
        AccountResolver,
        "resolve",
        side_effect=AssertionError("write during preparation"),
    )
    mocker.patch.object(
        ImportLogRepo,
        "begin_import",
        side_effect=AssertionError("write during preparation"),
    )
    prepared = service.prepare_tabular_import(
        path,
        ImportRequest(
            overrides={
                "transaction_date": "Date",
                "amount": "Transaction Credit",
                "description": "Description",
            },
            omitted_fields=frozenset({"status"}),
            sign=sign,
        ),
        source_bytes=path.read_bytes(),
    )
    assert prepared.plan is not None
    assert "status" not in prepared.plan.field_mapping
    assert prepared.confirmation is not None
    assert prepared.confirmation.reason == (
        "sign_convention" if sign is None else "account_confirmation"
    )
    if sign is None:
        from moneybin.extractors.tabular import readers

        read = mocker.spy(readers, "read_file")
        try:
            following = service.prepare_tabular_import(
                path,
                ImportRequest(sign="negative_is_income"),
                source_bytes=path.read_bytes(),
                reviewed_plan=prepared.plan,
            )
        except Exception as exc:
            pytest.fail(
                f"Replay failed: {exc}; expected={prepared.plan.header_signature!r}; actual={read.spy_return.df.columns!r}"
            )
        assert following.confirmation is not None
        assert following.confirmation.reason == "account_confirmation"
    row = db.conn.execute("SELECT count(*) FROM raw.tabular_transactions").fetchone()
    assert row is not None and row[0] == 0
    row = db.conn.execute("SELECT count(*) FROM app.import_log").fetchone()
    assert row is not None and row[0] == 0


def _every_row(db: Database) -> dict[str, list[tuple[object, ...]]]:
    """Every row of every table, so no write can go unnoticed."""
    tables = db.conn.execute(
        "SELECT schema_name, table_name FROM duckdb_tables() WHERE NOT internal"
    ).fetchall()
    return {
        f"{schema}.{table}": sorted(
            db.conn.execute(f'SELECT * FROM "{schema}"."{table}"').fetchall(),  # noqa: S608  # names from the catalog, test only
            key=repr,
        )
        for schema, table in tables
    }


@pytest.mark.parametrize(
    ("text", "request_", "reason"),
    [
        ("Date,Amount,Description\n2026-01-01,-2,Coffee\n", {}, "unknown_layout"),
        (
            "Date,Amount,Description\nsoon,-2,Coffee\n",
            {"confirm": True},
            "unreadable_date",
        ),
        (
            "Date,Transaction Credit,Description\n2026-01-01,-2,Coffee\n",
            {"confirm": True},
            "sign_convention",
        ),
        (
            "Date,Amount,Description\n2026-01-01,-2,Coffee\n",
            {"confirm": True},
            "account_confirmation",
        ),
        (
            "Date,Amount,Description\n2026-01-01,-2,Coffee\n",
            {"confirm": True, "new_account": "Checking"},
            None,
        ),
    ],
)
def test_preparing_writes_nothing_and_returns_a_plan_or_a_question(
    db: Database,
    tmp_path: Path,
    text: str,
    request_: dict[str, Any],
    reason: str | None,
) -> None:
    from moneybin.services.import_service import ImportService

    path = tmp_path / "statement.csv"
    path.write_text(text)
    before = _every_row(db)

    prepared = ImportService(db).prepare_tabular_import(
        path, ImportRequest(**request_), source_bytes=path.read_bytes()
    )

    assert _every_row(db) == before
    question = prepared.confirmation
    assert (question.reason if question else None) == reason
    assert (prepared.load is None) == (reason is not None)


def test_preparing_again_reuses_a_read_only_while_it_still_fits(
    db: Database, tmp_path: Path, mocker: MockerFixture
) -> None:
    from moneybin.extractors.tabular import readers
    from moneybin.services.import_service import ImportService

    path = tmp_path / "statement.csv"
    path.write_text("Date,Amount,Description\n2026-01-01,-2,Coffee\n")
    service = ImportService(db)
    read = mocker.spy(readers, "read_file")
    asked = service.prepare_tabular_import(
        path, ImportRequest(confirm=True), source_bytes=path.read_bytes()
    )
    answer = ImportRequest(confirm=True, account_bindings={"@0": "new"})

    answered = service.prepare_tabular_import(
        path, answer, source_bytes=path.read_bytes(), held_read=asked.read
    )
    assert answered.importable_rows == 1
    assert read.call_count == 1

    path.write_text("Date,Amount,Description\n2026-01-01,-2,Coffee\n2026-01-02,3,Tea\n")
    changed = service.prepare_tabular_import(
        path, answer, source_bytes=path.read_bytes(), held_read=asked.read
    )
    assert changed.importable_rows == 2
    assert read.call_count == 2


@pytest.mark.parametrize(
    "omitted",
    [
        "transaction_date",
        "description",
        "amount",
        "debit_amount",
        "credit_amount",
        "unknown",
    ],
)
def test_private_omissions_refuse_required_or_unknown_fields_before_writing(
    db: Database,
    tmp_path: Path,
    omitted: str,
) -> None:
    from moneybin.services.import_service import ImportService

    path = tmp_path / "optional.csv"
    path.write_text("Date,Amount,Description,State\n2026-01-01,-2,Example,WA\n")
    with pytest.raises(ValueError, match="optional destination"):
        ImportService(db).import_file(
            path, ImportRequest(omitted_fields=frozenset({omitted})), refresh=False
        )
    count = db.conn.execute("SELECT count(*) FROM raw.tabular_transactions").fetchone()
    assert count is not None and count[0] == 0


@pytest.mark.parametrize("mode", ["implicit", "explicit", "reviewed"])
def test_private_omissions_refuse_saved_or_reviewed_precedence_before_writing(
    db: Database,
    tmp_path: Path,
    mode: str,
) -> None:
    from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
    from moneybin.services.import_service import ImportService, ReviewedTabularPlan

    path = tmp_path / "optional.csv"
    path.write_text("Date,Amount,Description,State\n2026-01-01,-2,Example,WA\n")
    mapping = {
        "transaction_date": "Date",
        "amount": "Amount",
        "description": "Description",
        "status": "State",
    }
    save_format_to_db(
        db,
        TabularFormat(
            name="optional",
            institution_name="Fixture",
            file_type="csv",
            header_signature=["Date", "Amount", "Description", "State"],
            field_mapping=mapping,
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
            number_format="us",
        ),
        actor="test",
    )
    format_name: str | None = None
    reviewed_plan: ReviewedTabularPlan | None = None
    if mode == "explicit":
        format_name = "optional"
    elif mode == "reviewed":
        reviewed_plan = ReviewedTabularPlan(
            file_type="csv",
            delimiter=",",
            encoding="utf-8",
            file_size=path.stat().st_size,
            field_mapping=mapping,
            date_format="%Y-%m-%d",
            sign_convention="negative_is_expense",
            number_format="us",
            is_multi_account=False,
            confidence="high",
            skip_rows=0,
            has_header=True,
            rows_in_file=1,
            rows_skipped_trailing=0,
            header_row_looks_like_data=False,
            header_signature=sorted(["Date", "Amount", "Description", "State"]),
            flagged_fields=[],
        )
    before = db.conn.execute("SELECT count(*) FROM app.audit_log").fetchone()
    assert before is not None
    with pytest.raises(ValueError, match="fresh tabular mapping"):
        ImportService(db).import_file(
            path,
            ImportRequest(
                omitted_fields=frozenset({"status"}), format_name=format_name
            ),
            refresh=False,
            reviewed_plan=reviewed_plan,
        )
    assert db.conn.execute("SELECT count(*) FROM app.audit_log").fetchone() == before
    count = db.conn.execute("SELECT count(*) FROM raw.tabular_transactions").fetchone()
    assert count is not None and count[0] == 0


def _make_mapping_result(
    *,
    score: float,
    confidence: str,
    field_mapping: dict[str, str] | None = None,
    sign_needs_confirmation: bool = False,
    sign_convention: str = "negative_is_expense",
    sign_evidence_header: str | None = None,
    date_format: str | None = "%Y-%m-%d",
) -> object:
    """Return a MappingResult-like object with the given confidence and score.

    ``date_format=None`` is the detector saying it never read the date column —
    the case that used to be papered over with a fabricated ``"%Y-%m-%d"``.
    """
    from moneybin.extractors.tabular.column_mapper import MappingResult

    if field_mapping is None:
        field_mapping = {
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "Description",
        }
    return MappingResult(
        field_mapping=field_mapping,
        confidence=confidence,  # type: ignore[arg-type]
        date_format=date_format,
        number_format="us",
        sign_convention=sign_convention,  # type: ignore[arg-type]  # test fixture accepts every supported convention
        sign_needs_confirmation=sign_needs_confirmation,
        sign_evidence_header=sign_evidence_header,
        is_multi_account=False,
        unmapped_columns=["Balance"],
        flagged_fields=[],
        sample_values={
            "transaction_date": ["2026-01-05"],
            "amount": ["-52.30"],
        },
        score=score,
        missing_required=(),
    )


def _make_stale_skip_format_fixture(db: Database, tmp_path: Path, name: str) -> Path:
    """Write a headed CSV and save a format whose skip_rows skips past it.

    Reproduces the only reachable cause of ``header_row_consumed``: a saved
    format's ``skip_rows`` was tuned against a preamble line this export no
    longer has, so the explicit skip now lands on the first transaction.
    """
    from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db

    csv = tmp_path / f"{name}.csv"
    csv.write_text(
        "Date,Amount,Description\n2026-01-05,-4.50,Coffee\n2026-01-06,100.00,Payroll\n",
        encoding="utf-8",
    )
    save_format_to_db(
        db,
        TabularFormat(
            name=name,
            institution_name="Test",
            file_type="csv",
            delimiter=",",
            encoding="utf-8",
            header_signature=["date", "amount", "description"],
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Description",
            },
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
            number_format="us",
            skip_rows=1,
        ),
        actor="test",
    )
    return csv


class TestDetectFileType:
    """Test that file extensions are detected correctly."""

    def test_csv_detected(self) -> None:
        assert _detect_file_type(Path("test.csv")) == "tabular"

    def test_tsv_detected(self) -> None:
        assert _detect_file_type(Path("test.tsv")) == "tabular"

    def test_xlsx_detected(self) -> None:
        assert _detect_file_type(Path("test.xlsx")) == "tabular"

    def test_parquet_detected(self) -> None:
        assert _detect_file_type(Path("test.parquet")) == "tabular"

    def test_feather_detected(self) -> None:
        assert _detect_file_type(Path("test.feather")) == "tabular"

    def test_txt_detected(self) -> None:
        assert _detect_file_type(Path("test.txt")) == "tabular"

    def test_ofx_still_works(self) -> None:
        assert _detect_file_type(Path("test.ofx")) == "ofx"

    def test_pdf_detected(self) -> None:
        """PDF is supported via the seed import path (Phase 1)."""
        assert _detect_file_type(Path("test.pdf")) == "pdf"

    def test_unsupported_extension_raises(self) -> None:
        with pytest.raises(ValueError, match="Unsupported file type"):
            _detect_file_type(Path("test.jpg"))


def test_resolved_mapping_round_trip() -> None:
    """ResolvedMapping is constructible and exposes the resolved tabular fields."""
    from moneybin.services.import_service import ResolvedMapping

    rm = ResolvedMapping(
        field_mapping={"transaction_date": "Date", "amount": "Amt"},
        date_format="%Y-%m-%d",
        sign_convention="negative_is_expense",
        number_format="us",
        is_multi_account=False,
        confidence="high",
    )
    assert rm.field_mapping["amount"] == "Amt"
    assert rm.sign_convention == "negative_is_expense"
    # Frozen — assignment must raise
    import dataclasses

    try:
        rm.confidence = "low"  # type: ignore[misc]
    except dataclasses.FrozenInstanceError:
        pass
    else:
        raise AssertionError("ResolvedMapping must be frozen")


@pytest.mark.parametrize(
    ("plan_overrides", "message"),
    [
        (
            {"header_signature": ["Amount", "Date", "Wrong"]},
            "header signature",
        ),
        ({"rows_in_file": 3}, "row accounting"),
        (
            {
                "field_mapping": {
                    "transaction_date": "Date",
                    "amount": "Missing",
                    "description": "Description",
                }
            },
            "unavailable columns",
        ),
    ],
)
def test_reviewed_plan_rejects_parse_or_mapping_drift(
    db: Database,
    tmp_path: Path,
    plan_overrides: dict[str, object],
    message: str,
) -> None:
    import polars as pl

    from moneybin.errors import UserError
    from moneybin.services.import_service import ImportService, ReviewedTabularPlan

    csv_file = tmp_path / "reviewed.csv"
    csv_file.write_text(
        "Date,Description,Amount\n2026-01-05,Coffee,-4.75\n",
        encoding="utf-8",
    )
    plan_kwargs: dict[str, object] = {
        "file_type": "csv",
        "delimiter": ",",
        "encoding": "utf-8",
        "file_size": csv_file.stat().st_size,
        "field_mapping": {
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "Description",
        },
        "date_format": "%Y-%m-%d",
        "sign_convention": "negative_is_expense",
        "number_format": "us",
        "is_multi_account": False,
        "confidence": "high",
        "skip_rows": 0,
        "has_header": True,
        "rows_in_file": 2,
        "rows_skipped_trailing": 0,
        "header_row_looks_like_data": False,
        "header_signature": ["Amount", "Date", "Description"],
        "flagged_fields": [],
    }
    plan_kwargs.update(plan_overrides)
    reviewed_plan = ReviewedTabularPlan(**plan_kwargs)  # type: ignore[arg-type]  # parametrized valid dataclass fields
    read_result = type(
        "ReadResult",
        (),
        {
            "df": pl.DataFrame({
                "Date": ["2026-01-05"],
                "Description": ["Coffee"],
                "Amount": ["-4.75"],
            }),
            "rows_in_file": 2,
        },
    )()

    with (
        patch(
            "moneybin.extractors.tabular.readers.read_file",
            return_value=read_result,
        ),
        pytest.raises(UserError, match=message) as exc,
    ):
        ImportService(db).import_file(
            csv_file,
            ImportRequest(save_format=False),
            reviewed_plan=reviewed_plan,
            refresh=False,
        )

    assert exc.value.code == "import_preview_plan_mismatch"


def test_a_missing_required_field_outranks_an_unreadable_date(
    db: Database, tmp_path: Path
) -> None:
    """The reason must name a cause the caller's next action can answer.

    Both unreadable_date actions only remap the date column or supply a
    format. When another required destination is still missing, neither
    supplies it, so the caller corrects the date, re-previews, and is refused
    again — a loop with no instruction that resolves it. unknown_layout's hint
    asks for the mapping actually needed.
    """
    import polars as pl

    from moneybin.services.import_confirmation import ImportConfirmationRequiredError
    from moneybin.services.import_service import ImportService, ReviewedTabularPlan

    csv_file = tmp_path / "no_amount.csv"
    csv_file.write_text("Date,Description\nnot-a-date,Coffee\n", encoding="utf-8")
    reviewed_plan = ReviewedTabularPlan(
        file_type="csv",
        delimiter=",",
        encoding="utf-8",
        file_size=csv_file.stat().st_size,
        # transaction_date IS mapped and unreadable, and `amount` is absent.
        field_mapping={"transaction_date": "Date", "description": "Description"},
        date_format=None,
        sign_convention="negative_is_expense",
        number_format="us",
        is_multi_account=False,
        confidence="low",
        skip_rows=0,
        has_header=True,
        rows_in_file=2,
        rows_skipped_trailing=0,
        header_row_looks_like_data=False,
        header_signature=["Date", "Description"],
        flagged_fields=[],
    )
    read_result = type(
        "ReadResult",
        (),
        {
            "df": pl.DataFrame({"Date": ["not-a-date"], "Description": ["Coffee"]}),
            "rows_in_file": 2,
            "header_row_looks_like_data": False,
        },
    )()

    with (
        patch(
            "moneybin.extractors.tabular.readers.read_file",
            return_value=read_result,
        ),
        pytest.raises(ImportConfirmationRequiredError) as exc,
    ):
        ImportService(db).import_file(
            csv_file,
            ImportRequest(save_format=False),
            reviewed_plan=reviewed_plan,
            refresh=False,
        )

    assert exc.value.outcome.reason == "unknown_layout"
    assert "amount" in exc.value.outcome.confidence.missing_required


def test_a_declined_reviewed_plan_keeps_the_preview_s_flagged_evidence(
    db: Database, tmp_path: Path
) -> None:
    """The refusal must re-score against the flagged set the caller reviewed.

    Regression: the re-score passed an empty flagged list, so a plan the
    preview scored 0.85 came back as score=1.0 beside tier="low" — an envelope
    that contradicts itself and names none of the fields that earned the tier,
    leaving the agent nothing to correct.
    """
    import polars as pl

    from moneybin.services.import_confirmation import ImportConfirmationRequiredError
    from moneybin.services.import_service import ImportService, ReviewedTabularPlan

    csv_file = tmp_path / "flagged.csv"
    csv_file.write_text(
        "Date,Description,Amount\n2026-01-05,Coffee,-4.75\n",
        encoding="utf-8",
    )
    reviewed_plan = ReviewedTabularPlan(
        file_type="csv",
        delimiter=",",
        encoding="utf-8",
        file_size=csv_file.stat().st_size,
        field_mapping={
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "Description",
        },
        date_format="%Y-%m-%d",
        sign_convention="negative_is_expense",
        number_format="us",
        is_multi_account=False,
        confidence="low",
        skip_rows=0,
        has_header=True,
        rows_in_file=2,
        rows_skipped_trailing=0,
        header_row_looks_like_data=False,
        header_signature=["Amount", "Date", "Description"],
        flagged_fields=["description"],
    )
    read_result = type(
        "ReadResult",
        (),
        {
            "df": pl.DataFrame({
                "Date": ["2026-01-05"],
                "Description": ["Coffee"],
                "Amount": ["-4.75"],
            }),
            "rows_in_file": 2,
        },
    )()

    with (
        patch(
            "moneybin.extractors.tabular.readers.read_file",
            return_value=read_result,
        ),
        pytest.raises(ImportConfirmationRequiredError) as exc,
    ):
        ImportService(db).import_file(
            csv_file,
            ImportRequest(save_format=False),
            reviewed_plan=reviewed_plan,
            refresh=False,
        )

    confidence = exc.value.outcome.confidence
    assert confidence.tier == "low"
    # A complete mapping with a readable date and a flagged field scores 0.85;
    # dropping the flagged set re-scores it as a clean 1.0.
    assert confidence.score == 0.85
    assert confidence.flagged == ("description",)


def test_reimport_writes_single_accepted_source_native_link(
    db: Database,
) -> None:
    """Re-importing the same single-account CSV is idempotent in app.account_links.

    The account block now routes through AccountResolver for its side effect
    (the native->canonical source_native mapping). On the second import the
    resolver's strong-confirmer step adopts the existing link instead of
    minting a new one, so exactly one accepted source_native row persists for
    (source_type, source_origin, ref_value) — the wiring-level idempotency
    guarantee. confirm=True bypasses the first-encounter mapping gate;
    refresh=False skips the SQLMesh apply (no core.dim_accounts needed here).
    """
    from moneybin.services.import_service import ImportService

    svc = ImportService(db)
    for request in (
        ImportRequest(new_account="Reimport Test", force=True, confirm=True),
        ImportRequest(account="Reimport Test", force=True, confirm=True),
    ):
        result = import_answering_gate(
            svc,
            _STANDARD_CSV,
            request,
            refresh=False,
        )
        assert result.import_id is not None

    # slugify("Reimport Test") is the native key; source_origin falls back
    # to the same slug when no registered format matched.
    row = db.execute(
        """
        SELECT COUNT(*) FROM app.account_links
        WHERE status = 'accepted' AND ref_kind = 'source_native'
          AND source_type = 'csv' AND ref_value = ?
        """,
        ["reimport-test"],
    ).fetchone()
    assert row is not None and row[0] == 1


def test_single_account_csv_captures_last4_from_label(
    db: Database,
) -> None:
    """Parsed last4 from account label lands in raw.tabular_accounts.account_number_masked.

    A single-account CSV imported with an account label embedding the last 4
    lands ****NNNN in raw.tabular_accounts.account_number_masked (Decision 8
    capture), so dim_accounts can derive last_four even before any user edit.
    """
    from moneybin.services.import_service import ImportService

    svc = ImportService(db)
    import_answering_gate(
        svc,
        _STANDARD_CSV,
        ImportRequest(new_account="WF Checking (...1212)", confirm=True),
        refresh=False,
    )
    masked = db.execute(
        """
        SELECT account_number_masked FROM raw.tabular_accounts
        WHERE source_type IN ('csv', 'tsv', 'excel')
        """
    ).fetchone()
    assert masked is not None and masked[0] == "****1212", masked


def test_bare_tabular_source_account_states_no_label(
    db: Database, mocker: MockerFixture
) -> None:
    """A file that names no account has no label, only a key from its filename.

    A placeholder presented as a label would become the account's name and
    match other accounts by name.
    """
    from moneybin.services.account_resolver import AccountResolver
    from moneybin.services.import_service import ImportService

    propose_spy = mocker.spy(AccountResolver, "propose")
    svc = ImportService(db)
    import_answering_gate(
        svc, _STANDARD_CSV, ImportRequest(confirm=True), refresh=False
    )

    [call] = propose_spy.call_args_list
    src = call.args[1]
    assert src.source_label is None


def test_pinned_csv_import_keeps_the_files_own_key_on_the_raw_row(
    db: Database,
) -> None:
    """``--account`` states which account a file belongs to, not what it is called.

    ``raw.tabular_accounts.source_account_key`` is contract-defined as the source's own
    key — the ``source_native`` ref ``prep.stg_tabular__accounts`` joins on.
    Overwriting it with the pinned canonical id makes one column mean two things
    by import flag, self-maps the link the pin writes, and blinds the
    contradicting-binding gate, which looks the key up by that same field.
    """
    from moneybin.services.import_service import ImportService

    svc = ImportService(db)
    # A first, unpinned import mints a real account to pin the second one to.
    import_answering_gate(
        svc,
        _STANDARD_CSV,
        ImportRequest(new_account="Primary Checking", confirm=True),
        refresh=False,
    )
    minted = db.execute(
        """
        SELECT account_id FROM app.account_links
        WHERE status = 'accepted' AND ref_kind = 'source_native'
          AND ref_value = ?
        """,
        ["primary-checking"],
    ).fetchone()
    assert minted is not None, "first import wrote no source_native link"
    canonical_id = minted[0]

    # A second, different file pinned onto that same account.
    import_answering_gate(
        svc,
        _CHASE_CSV,
        ImportRequest(account=canonical_id, confirm=True),
        refresh=False,
    )

    rows = db.execute(
        "SELECT source_account_key FROM raw.tabular_accounts WHERE source_file LIKE ?",
        [f"%{_CHASE_CSV.name}"],
    ).fetchall()
    assert len(rows) == 1
    assert rows[0][0] != canonical_id


_BIND_TEST_ACCOUNT = {"test": "new"}


class TestTabularConfirmationFlow:
    """Verify that _import_tabular surfaces ImportConfirmationRequiredError.

    Each test patches map_columns to inject a controlled MappingResult so
    the service logic under test is the resolve_or_confirm routing, not the
    detection heuristics.
    """

    def test_first_contact_confirmation_samples_show_the_rendered_memo_text(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A first-contact confirmation's samples must match the import.

        A ``Memo`` column openpyxl types as a date (unrelated to
        ``transaction_date``) maps to the ``memo`` field via header alias.
        The confirmation-required proposal's samples must show ``Memo``'s
        RAW text -- the real import never renders it, since
        ``normalize_excel_date_columns_after_mapping`` only touches
        date-typed destination fields, not every native column the
        (thrown-away) detection copy renders.
        """
        import openpyxl

        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description", "Memo"])
        ws.append([
            datetime.date(2026, 1, 1),
            -4.50,
            "Coffee",
            datetime.date(2026, 1, 15),
        ])
        ws.append([
            datetime.date(2026, 1, 2),
            100.00,
            "Salary",
            datetime.date(2026, 1, 16),
        ])
        xlsx = tmp_path / "first_contact_memo_native.xlsx"
        wb.save(xlsx)

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                xlsx, ImportRequest(new_account="test"), refresh=False
            )

        samples = exc_info.value.outcome.samples
        assert samples["memo"] == ["2026-01-15 00:00:00", "2026-01-16 00:00:00"]

    def test_low_confidence_raises_confirmation_required(self, db: Database) -> None:
        """Low-tier detection must raise ImportConfirmationRequiredError."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        low_result = _make_mapping_result(score=0.3, confidence="low")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=low_result,
        ):
            with pytest.raises(ImportConfirmationRequiredError) as exc_info:
                ImportService(db).import_file(
                    _STANDARD_CSV, ImportRequest(new_account="test"), refresh=False
                )
        assert exc_info.value.outcome.channel == "tabular"
        assert exc_info.value.outcome.confidence.tier == "low"

    def test_medium_confidence_now_gates(self, db: Database) -> None:
        """Medium-tier no longer waves through; must raise ImportConfirmationRequiredError."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        med_result = _make_mapping_result(score=0.75, confidence="medium")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=med_result,
        ):
            with pytest.raises(ImportConfirmationRequiredError) as exc_info:
                ImportService(db).import_file(
                    _STANDARD_CSV, ImportRequest(new_account="test"), refresh=False
                )
        assert exc_info.value.outcome.confidence.tier == "medium"

    def test_high_confidence_human_still_gates(self, db: Database) -> None:
        """High-tier, human caller, no signal -> ConfirmationRequired (first encounter)."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        high_result = _make_mapping_result(score=0.95, confidence="high")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=high_result,
        ):
            with pytest.raises(ImportConfirmationRequiredError):
                ImportService(db).import_file(
                    _STANDARD_CSV, ImportRequest(new_account="test"), refresh=False
                )

    def test_agent_actor_kind_no_self_accept_when_gate_closed(
        self, db: Database
    ) -> None:
        """actor_kind='agent' with self_accept_high=False still surfaces."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        high_result = _make_mapping_result(score=0.95, confidence="high")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=high_result,
        ):
            with pytest.raises(ImportConfirmationRequiredError):
                ImportService(db).import_file(
                    _STANDARD_CSV,
                    ImportRequest(new_account="test"),
                    refresh=False,
                    actor_kind="agent",
                )

    def test_agent_self_accepts_when_gate_open(
        self,
        db: Database,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """actor_kind='agent' + self_accept_high=True via settings + high -> data loads.

        Exercises the real settings → self_accept_enabled wiring (not by patching
        resolve_or_confirm) so a config misconfiguration would surface here.
        """
        from moneybin import config as config_module
        from moneybin.config import (
            clear_settings_cache,
            get_settings,
            set_current_profile,
        )
        from moneybin.services.import_service import ImportService

        monkeypatch.setenv("MONEYBIN_IMPORT___SELF_ACCEPT_HIGH", "true")
        clear_settings_cache()
        monkeypatch.setattr(config_module, "_current_profile", None)
        monkeypatch.setattr(config_module, "_current_settings", None)
        set_current_profile("test")
        assert get_settings().import_.self_accept_high is True

        high_result = _make_mapping_result(score=0.95, confidence="high")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=high_result,
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(new_account="test", account_bindings=_BIND_TEST_ACCOUNT),
                refresh=False,
                actor_kind="agent",
            )
        assert result.import_id is not None

    def test_confirm_true_accepts_high(self, db: Database) -> None:
        """confirm=True acts as Accept signal; Resolved -> data loads."""
        from moneybin.services.import_service import ImportService

        high_result = _make_mapping_result(score=0.95, confidence="high")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=high_result,
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                ),
                refresh=False,
            )
        assert result.import_id is not None

    def test_confirm_refuses_a_plan_whose_date_column_was_never_read(
        self, db: Database
    ) -> None:
        """confirm=True must not resolve a plan the loader parses to zero rows.

        Regression: resolve_or_confirm's Accept branch only special-cases `low`,
        so a medium plan whose date column header-matched but whose values
        detect_date_format could not read resolved unconditionally, and a
        fabricated "%Y-%m-%d" carried it into the loader — every row dropped
        while the import reported success. Live via
        `moneybin import confirm <file> --accept`.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=undated,
        ):
            with pytest.raises(ImportConfirmationRequiredError) as exc_info:
                ImportService(db).import_file(
                    _STANDARD_CSV,
                    ImportRequest(new_account="test", confirm=True),
                    refresh=False,
                )
        outcome = exc_info.value.outcome
        # The date column IS mapped; its values are what nothing could read, so
        # the refusal names the one recovery that changes them.
        assert outcome.reason == "unreadable_date"
        # Keep the detected tier: filing a medium failure under "low" would
        # contradict the preview the caller already holds.
        assert outcome.confidence.tier == "medium"

    def test_first_contact_headerless_xlsx_imports_without_confirmation(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A headerless XLSX must import cleanly on first contact (MB-449).

        _read_excel used to compute header_row_looks_like_data unconditionally,
        because pl.read_excel always consumed row 0 as the header — so a
        headerless sheet's real first transaction was eaten and the import
        refused with reason="header_row_consumed" on every first contact.
        Excel now shares _classify_header_rows with the CSV/Parquet readers:
        a genuinely headerless sheet is detected as such, no data row is
        consumed, and both rows load like the CSV/Parquet equivalent would.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["2026-07-01", -4.50, "Coffee"])
        ws.append(["2026-07-02", 100.00, "Salary"])
        xlsx = tmp_path / "headerless.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_data_rows_before_an_auto_detected_header_surface_not_silently_drop(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Auto-detection must not silently discard real leading transactions.

        Codex finding: ``_classify_header_rows``'s pass 1 scans for a
        header-like row followed by data, with no check that no EARLIER
        qualifying row already looked like data. A file shaped
        data/data/header/data (two real transactions, then a row that
        happens to read as labels, then one more transaction) made pass 1
        pick the header-like row at index 2 and skip_rows=2 — silently
        discarding the two real transactions above it as "preamble", with
        no signal raised (``header_row_looks_like_data`` was computed only
        for an explicit skip_rows, so it stayed False here).

        This shape is genuinely ambiguous — the classifier cannot tell "two
        real transactions before a coincidentally header-like row" from "an
        opening/closing-balance summary line before the real header" (see
        test_summary_row_above_header_not_headerless in test_readers.py,
        which intentionally keeps that second case silent). Fixed via the
        DISMISSIBLE ``header_position_ambiguous`` reason (a later Codex
        finding caught the first fix routing this into ``header_row_
        consumed``, which is UNCONFIRMABLE by design — that blocked a
        legitimate summary-row file even with ``confirm=True``).

        On first contact, an unconfirmed mapping ALWAYS reaches
        `resolve_or_confirm`'s own `ConfirmationRequired` (a human caller
        with no signal never self-accepts, per Req 4) — but
        `classify_unconfirmable_plan` now reclassifies that generic outcome
        into `header_position_ambiguous` whenever the signal is present, so
        the caller's FIRST message already names the header inference
        instead of a generic "unknown layout, pass --confirm" — that generic
        message let confirm=True get accepted as ratification of a risk the
        user was never shown, dismissible but uninformative, which
        design-principles.md "Magic stays visible" treats as equivalent to
        silent.
        `test_matched_format_header_position_ambiguous_is_dismissible`
        below isolates the LATER, Resolved-outcome gate via a
        matched_format import, which bypasses resolve_or_confirm entirely.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "data_before_header.csv"
        csv.write_text(
            "2026-01-01,42.50,Coffee\n"
            "2026-01-02,10.00,Tea\n"
            "Date,Amount,Description\n"
            "2026-01-03,5.00,Snack\n",
            encoding="utf-8",
        )

        # The caller's first message must already name the real inference.
        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                csv,
                ImportRequest(new_account="test", confirm=False, save_format=False),
                refresh=False,
            )
        assert exc_info.value.outcome.reason == "header_position_ambiguous"

        # Before the header_position_ambiguous fix, this raised
        # header_row_consumed and confirm=True could not clear it — the
        # regression an earlier round's coordinator flagged.
        result = ImportService(db).import_file(
            csv,
            ImportRequest(new_account="test2", confirm=True, save_format=False),
            refresh=False,
        )
        assert result.rows_loaded == 1

    def test_matched_format_header_position_ambiguous_is_dismissible(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Isolate the header_position_ambiguous gate via matched_format.

        A saved format whose skip_rows is 0 (falsy) re-runs auto-detection
        live on every import and bypasses resolve_or_confirm entirely (the
        mapping is already known), so this is the cleanest way to see the
        gate's own reason rather than the generic first-contact
        ``unknown_layout`` mapping-confirmation gate.
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "data_before_header.csv"
        csv.write_text(
            "2026-01-01,42.50,Coffee\n"
            "2026-01-02,10.00,Tea\n"
            "Date,Amount,Description\n"
            "2026-01-03,5.00,Snack\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="ambiguous_fixture",
                institution_name="Test",
                file_type="csv",
                delimiter=",",
                encoding="utf-8",
                header_signature=["Date", "Amount", "Description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                skip_rows=0,
            ),
            actor="test",
        )

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=False,
                    format_name="ambiguous_fixture",
                    save_format=False,
                ),
                refresh=False,
            )
        assert exc_info.value.outcome.reason == "header_position_ambiguous"
        # The refusal must carry the actual disputed row, not just the flag
        # -- a caller ratifying with --confirm has to be able to see it.
        assert exc_info.value.outcome.header_position_ambiguous_rows == (
            ("2026-01-01", "42.50", "Coffee"),
            ("2026-01-02", "10.00", "Tea"),
        )
        # And the header row's own full positional cells, from the same
        # physical sample -- disputed_row_fields resolves column identity
        # by position against these, never against the (possibly
        # column-dropped) df.columns.
        assert exc_info.value.outcome.header_position_ambiguous_header_cells == (
            "Date",
            "Amount",
            "Description",
        )

        result = ImportService(db).import_file(
            csv,
            ImportRequest(
                new_account="test2",
                confirm=True,
                format_name="ambiguous_fixture",
                save_format=False,
            ),
            refresh=False,
        )
        assert result.rows_loaded == 1

    def test_reviewed_plan_header_position_ambiguous_ratifies_without_confirm(
        self, db: Database, tmp_path: Path, caplog: LogCaptureFixture
    ) -> None:
        """Replaying the plan IS the ratification -- confirm=True is not required.

        Per ConfirmationRequired's docstring: a reviewed_plan replay already
        showed header_position_ambiguous in its own preview before the
        caller chose to call import_confirm, so calling confirm on THAT
        plan ratifies it regardless of the confirm= argument's value.
        Also verifies the two coverage gaps beside it: the declined counter
        must stay flat on this ratified path (mirrors
        test_an_ambiguous_header_refusal_does_not_also_record_overridden's
        snapshot pattern), and the ratified-path warning must fire with no
        row content in it (a disputed row can carry an account number).
        """
        import logging

        from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL
        from moneybin.services.import_service import ImportService, ReviewedTabularPlan

        csv_file = tmp_path / "ambiguous_replay.csv"
        csv_file.write_text(
            "2026-01-01,42.50,Coffee\nDate,Amount,Description\n2026-01-02,10.00,Tea\n",
            encoding="utf-8",
        )
        reviewed_plan = ReviewedTabularPlan(
            file_type="csv",
            delimiter=",",
            encoding="utf-8",
            file_size=csv_file.stat().st_size,
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Description",
            },
            date_format="%Y-%m-%d",
            sign_convention="negative_is_expense",
            number_format="us",
            is_multi_account=False,
            confidence="high",
            skip_rows=1,
            has_header=True,
            rows_in_file=3,
            rows_skipped_trailing=0,
            header_row_looks_like_data=False,
            header_signature=["Amount", "Date", "Description"],
            flagged_fields=[],
            header_position_ambiguous=True,
        )

        before_declined = IMPORT_CONFIRMATIONS_TOTAL.labels(
            channel="tabular", tier="high", outcome="declined"
        )._value.get()  # type: ignore[reportPrivateUsage]

        with caplog.at_level(logging.WARNING):
            result = ImportService(db).import_file(
                csv_file,
                ImportRequest(new_account="test", save_format=False),
                reviewed_plan=reviewed_plan,
                refresh=False,
            )

        assert result.rows_loaded == 1

        after_declined = IMPORT_CONFIRMATIONS_TOTAL.labels(
            channel="tabular", tier="high", outcome="declined"
        )._value.get()  # type: ignore[reportPrivateUsage]
        assert after_declined == before_declined

        warnings = [r.message for r in caplog.records if r.levelno == logging.WARNING]
        assert any("also reads as a" in msg for msg in warnings)
        # No row content (a disputed row can carry an account number) in
        # any warning this ratified path emits.
        assert not any("Coffee" in msg or "42.50" in msg for msg in warnings)

    def test_matched_format_summary_row_confirm_true_imports(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The exact regression: a legitimate summary row must import cleanly.

        Before the fix, ``header_position_ambiguous`` was folded into
        ``header_row_consumed`` (unconfirmable), so even a genuine
        opening-balance preamble like this one — the case
        ``test_summary_row_above_header_not_headerless`` (test_readers.py)
        proves the READER handles correctly — became permanently
        unimportable at the service layer, regardless of ``confirm=True``.
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "summary.csv"
        csv.write_text(
            "2026-01-01,100.00\n"
            "Date,Amount,Description\n"
            "2026-01-02,42.50,Coffee\n"
            "2026-01-03,10.00,Tea\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="summary_fixture",
                institution_name="Test",
                file_type="csv",
                delimiter=",",
                encoding="utf-8",
                header_signature=["Date", "Amount", "Description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                skip_rows=0,
            ),
            actor="test",
        )

        result = ImportService(db).import_file(
            csv,
            ImportRequest(
                new_account="test",
                confirm=True,
                format_name="summary_fixture",
                save_format=False,
            ),
            refresh=False,
        )
        assert result.rows_loaded == 2

    def test_unrelated_mapping_override_does_not_ratify_header_position(
        self, db: Database, tmp_path: Path
    ) -> None:
        """An unrelated ``--mapping`` correction must not self-accept the gate.

        Codex finding: ``ratified_header_position`` used to include
        ``bool(overrides)``, so ANY override — even one that says nothing
        about the header — silently ratified the header-position guess.
        A caller correcting an unrelated column mapping never saw the
        ambiguity, which is exactly the self-accept
        design-principles.md's "Magic stays visible" forbids: "a weak or
        ambiguous inference always surfaces — and is never eligible for
        agent self-accept, regardless of confidence score." Only
        ``confirm=True`` (or replaying a ``reviewed_plan`` whose preview
        showed it) may ratify.
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "data_before_header.csv"
        csv.write_text(
            "2026-01-01,42.50,Coffee\n"
            "2026-01-02,10.00,Tea\n"
            "Date,Amount,Description\n"
            "2026-01-03,5.00,Snack\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="ambiguous_fixture",
                institution_name="Test",
                file_type="csv",
                delimiter=",",
                encoding="utf-8",
                header_signature=["Date", "Amount", "Description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                skip_rows=0,
            ),
            actor="test",
        )

        # A mapping override that re-affirms the (already-correct) description
        # column — says nothing about the header position — with confirm=False.
        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=False,
                    overrides={"description": "Description"},
                    format_name="ambiguous_fixture",
                    save_format=False,
                ),
                refresh=False,
            )
        assert exc_info.value.outcome.reason == "header_position_ambiguous"

        # confirm=True still ratifies, unaffected by this fix.
        result = ImportService(db).import_file(
            csv,
            ImportRequest(
                new_account="test2",
                confirm=True,
                format_name="ambiguous_fixture",
                save_format=False,
            ),
            refresh=False,
        )
        assert result.rows_loaded == 1

    def test_paginated_export_with_repeated_header_imports_without_confirmation(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A real header followed by data, a repeated header, then more data.

        Must import cleanly — the ambiguity fix must not start flagging
        a legitimately paginated export.

        Pass 1 returns on the FIRST header-like candidate it finds. Here
        that is the genuine header at row 0, which has no EARLIER qualifying
        row at all (there is nothing before it), so
        header_row_looks_like_data stays False and the file imports without
        a confirmation gate — unlike the ambiguous data-before-header shape
        above, where no header-like candidate exists until after real data.
        """
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "paginated.csv"
        csv.write_text(
            "Date,Amount,Description\n"
            "2026-01-01,42.50,Coffee\n"
            "2026-01-02,10.00,Tea\n"
            "Date,Amount,Description\n"
            "2026-01-03,5.00,Snack\n"
            "2026-01-04,8.25,Lunch\n",
            encoding="utf-8",
        )

        result = ImportService(db).import_file(
            csv,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        # 4 real transactions; the repeated header row is dropped by
        # _remove_repeated_headers, not counted as a transaction.
        assert result.rows_loaded == 4

    def test_headered_xlsx_with_native_date_cells_imports_completely(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A headered, spreadsheet-native XLSX must import end to end.

        Reviewer-flagged gap on the header-detection PR: this reader forces
        `infer_schema_length=0` (all-string columns), so `pl.read_excel`
        renders a native Excel date cell as an ISO datetime string
        ("2026-01-01 00:00:00") rather than a plain date. Every
        `_DATE_FORMATS` entry (date_detection.py) is date-only, so before the
        fix `detect_date_format` returned `(None, "low")` for the date
        column and the import was refused with reason="unreadable_date" —
        even on a normally-headered file, not just the headerless shape a
        prior fix addressed. `_excel_cell_text` already normalized this for
        the header-classification sample; the real values `pl.read_excel`
        returns needed the same treatment
        (`_normalize_excel_date_columns`).
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 7, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 7, 2), 100.00, "Salary"])
        xlsx = tmp_path / "native_dates_headered.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_matched_format_native_date_override_reformats_and_imports(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A non-ISO --date-format override on a matched native-date file.

        Must reformat the native cells into the override's own shape and
        import cleanly — not refuse, and not silently import zero rows.

        normalize_excel_date_columns_after_mapping re-renders every mapped
        column's native cells into the declared format cell-by-cell instead
        of flipping the format to ISO, so a saved/overridden non-ISO format
        like "%m/%d/%Y" is exactly as valid against a native-typed column as
        it always was against a text one — there is no "flip" left for a
        caller-declared bare format to be wrong about. A real format/data
        mismatch is still covered by
        test_a_date_format_override_that_cannot_read_the_column_is_refused
        and its sibling, both CSV-based and unaffected by this Excel-only
        normalization step.
        """
        import openpyxl

        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 1, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 1, 2), 100.00, "Salary"])
        xlsx = tmp_path / "native_date_matched.xlsx"
        wb.save(xlsx)

        save_format_to_db(
            db,
            TabularFormat(
                name="native_date_fixture",
                institution_name="Test",
                file_type="excel",
                delimiter=None,
                encoding="utf-8",
                header_signature=["Date", "Amount", "Description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%m/%d/%Y",
                number_format="us",
                skip_rows=0,
            ),
            actor="test",
        )

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                format_name="native_date_fixture",
                date_format="%m/%d/%Y",
                save_format=False,
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2
        transaction_dates = [
            row[0]
            for row in db.execute(
                "SELECT transaction_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert transaction_dates == [
            datetime.date(2026, 1, 1),
            datetime.date(2026, 1, 2),
        ]

    def test_matched_format_two_native_date_columns_populates_post_date(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Every mapped date field must normalize together, not just one.

        When both ``transaction_date`` and ``post_date`` map to native-Excel-
        date columns, both must be normalized together: rewriting only
        ``transaction_date`` flips ``effective_date_format`` to
        ``"%Y-%m-%d"`` while ``post_date`` stays raw ``"<date> 00:00:00"``
        text — a mismatch ``_parse_dates`` fails on non-fatally, so every
        ``post_date`` silently becomes NULL. The saved format's own persisted
        ``date_format`` ("%m/%d/%Y", never the file's actual shape) proves the
        fix does not depend on it matching either column's pre-rewrite text.
        """
        import openpyxl

        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Posted", "Amount", "Description"])
        ws.append([
            datetime.date(2026, 1, 1),
            datetime.date(2026, 1, 3),
            -4.50,
            "Coffee",
        ])
        ws.append([
            datetime.date(2026, 1, 2),
            datetime.date(2026, 1, 4),
            100.00,
            "Salary",
        ])
        xlsx = tmp_path / "two_native_dates.xlsx"
        wb.save(xlsx)

        save_format_to_db(
            db,
            TabularFormat(
                name="two_native_dates_fixture",
                institution_name="Test",
                file_type="excel",
                delimiter=None,
                encoding="utf-8",
                header_signature=["Date", "Posted", "Amount", "Description"],
                field_mapping={
                    "transaction_date": "Date",
                    "post_date": "Posted",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%m/%d/%Y",
                number_format="us",
                skip_rows=0,
            ),
            actor="test",
        )

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                format_name="two_native_dates_fixture",
                save_format=False,
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2
        post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert post_dates == [datetime.date(2026, 1, 3), datetime.date(2026, 1, 4)]

    def test_partial_override_post_date_aliased_later_is_not_null(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A first-contact partial ``--mapping`` must not orphan post_date.

        The caller names only ``transaction_date`` via an explicit override;
        no saved/matched format exists. ``post_date`` is resolved later, by
        ``map_columns``'s own alias detection over "Posted Date" — a column
        that was NOT in the caller's override and so never reached the
        pre-mapping normalization pass. Without the post-mapping pass,
        ``post_date`` stays raw "<date> 00:00:00" text, ``_parse_dates``
        fails on it non-fatally, and every row's ``post_date`` silently
        becomes NULL.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Posted Date", "Amount", "Description"])
        ws.append([
            datetime.date(2026, 1, 1),
            datetime.date(2026, 1, 3),
            -4.50,
            "Coffee",
        ])
        ws.append([
            datetime.date(2026, 1, 2),
            datetime.date(2026, 1, 4),
            100.00,
            "Salary",
        ])
        xlsx = tmp_path / "partial_override_post_date.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                overrides={"transaction_date": "Date"},
                save_format=False,
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2
        post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert post_dates == [datetime.date(2026, 1, 3), datetime.date(2026, 1, 4)]
        assert None not in post_dates

    def test_partial_override_naming_only_post_date_does_not_orphan_it(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A first-contact override naming ONLY post_date must not orphan it.

        D's headline round-14 counterexample: the caller names only
        ``post_date`` via an explicit override, with no --date-format.
        ``transaction_date`` is auto-discovered as TEXT in "%m/%d/%Y" (not
        ISO). If normalizing the caller's known mapping ever collapsed the
        real frame's native ``post_date`` cells to bare ISO before the
        final "%m/%d/%Y" format is known (rather than only a throwaway
        detection copy), the later render could no longer recognize them
        as native (already bare ISO, not midnight-shaped) and would leave
        them un-rendered — a shape "%m/%d/%Y" can't parse, silently NULL.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Posted", "Amount", "Description"])
        ws.append(["01/01/2026", datetime.date(2026, 1, 3), -4.50, "Coffee"])
        ws.append(["01/02/2026", datetime.date(2026, 1, 4), 100.00, "Salary"])
        xlsx = tmp_path / "partial_override_only_post_date.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                overrides={"post_date": "Posted"},
                save_format=False,
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2
        post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert post_dates == [datetime.date(2026, 1, 3), datetime.date(2026, 1, 4)]
        assert None not in post_dates

    def test_auto_detect_with_no_override_at_all_does_not_orphan_post_date(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The same provenance loss exists on the pure auto-detect path.

        No override at all: both transaction_date (text, "%m/%d/%Y") and
        post_date (native) are discovered by map_columns/header aliasing.
        Mirrors test_partial_override_naming_only_post_date_does_not_orphan_it
        without any caller-supplied mapping.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Posted Date", "Amount", "Description"])
        ws.append(["01/01/2026", datetime.date(2026, 1, 3), -4.50, "Coffee"])
        ws.append(["01/02/2026", datetime.date(2026, 1, 4), 100.00, "Salary"])
        xlsx = tmp_path / "auto_detect_native_post_date.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2
        post_dates = [
            row[0]
            for row in db.execute(
                "SELECT post_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert post_dates == [datetime.date(2026, 1, 3), datetime.date(2026, 1, 4)]
        assert None not in post_dates

    def test_date_format_override_validates_against_rendered_frame(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A declared --date-format must validate against what gets imported.

        A native Date column with NO --mapping override still imports
        under an explicit --date-format: the early override validation
        checks a render copy, not the raw detection copy, so a column
        map_columns only aliases in (never named by the caller) is still
        readable text by the time the override is checked against it.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 1, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 1, 2), 100.00, "Salary"])
        xlsx = tmp_path / "native_date_format_override_no_mapping.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%m/%d/%Y",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2
        transaction_dates = [
            row[0]
            for row in db.execute(
                "SELECT transaction_date FROM raw.tabular_transactions "
                "ORDER BY transaction_date"
            ).fetchall()
        ]
        assert transaction_dates == [
            datetime.date(2026, 1, 1),
            datetime.date(2026, 1, 2),
        ]

    def test_time_bearing_date_format_override_still_imports_native_date_xlsx(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A caller-declared time-bearing --date-format must not be defeated.

        Before Excel's native-date normalization existed, "%Y-%m-%d %H:%M:%S"
        was the only documented way to import this exact shape: fastexcel
        renders a native Excel date cell as "2026-07-01 00:00:00", and no
        _DATE_FORMATS entry is time-bearing. _normalize_excel_date_columns
        now runs on every read and would truncate that same column to
        "2026-07-01" before the override ever sees it, dropping the
        override's parse rate to 0% and turning a previously-working import
        into IMPORT_INVALID_DATE_FORMAT. A time-bearing override must skip
        normalization for this read so it still reads the column shape it
        names.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 7, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 7, 2), 100.00, "Salary"])
        xlsx = tmp_path / "native_dates_time_override.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%Y-%m-%d %H:%M:%S",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_bare_date_format_override_keeps_normalizing_native_date_xlsx(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A bare (no time component) --date-format must not disable normalization.

        Mirrors the sibling test above but proves the other direction: an
        override with no time component is asking for bare dates, so
        blanket-skipping normalization whenever ANY override is present
        would throw away this PR's own fix for a native-date Excel column
        (test_headered_xlsx_with_native_date_cells_imports_completely,
        just with an explicit rather than detected date format).
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 7, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 7, 2), 100.00, "Salary"])
        xlsx = tmp_path / "native_dates_bare_override.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%Y-%m-%d",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_implicitly_matched_saved_format_time_bearing_date_still_imports(
        self, db: Database, tmp_path: Path
    ) -> None:
        """An implicitly (header-signature) matched format must not be defeated.

        Ordering bug: Stage 2 (the read) used to normalize every native-date
        Excel column unconditionally, but a saved TabularFormat matched only
        by implicit header signature (no --format name) is resolved at
        Stage 3, in import_service.py, AFTER that read — so its persisted
        time-bearing date_format could never reach a gate living inside the
        reader. No --date-format override is passed here at all: the format
        is discovered purely by `fmt.matches_headers(headers)` matching this
        file's own "Date"/"Amount"/"Description" columns.
        """
        import openpyxl

        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 7, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 7, 2), 100.00, "Salary"])
        xlsx = tmp_path / "implicit_match_time_bearing.xlsx"
        wb.save(xlsx)

        save_format_to_db(
            db,
            TabularFormat(
                name="implicit_time_bearing_fixture",
                institution_name="Test",
                file_type="excel",
                header_signature=["date", "amount", "description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d %H:%M:%S",
                number_format="us",
            ),
            actor="test",
        )

        # No format_name= and no date_format= — the format must be found
        # purely by the implicit header-signature match in Stage 3.
        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_implicitly_matched_saved_format_date_only_still_imports_native_date_xlsx(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A matched format's date-only date_format must reconcile with the rewrite.

        A matched/reviewed format's persisted ``date_format`` must not be
        handed straight to ``ResolvedMapping`` when
        ``normalize_excel_date_columns_after_mapping`` has just rewritten
        the native-date column's text from "<date> 00:00:00" to bare ISO
        ("2026-07-01"). Every shipped built-in format (mint/tiller/ynab)
        declares a date-only ``%m/%d/%Y``-shaped format, so an .xlsx re-save
        of that same header layout implicitly matches by header signature,
        gets normalized to ISO text, and then fails to parse against the
        persisted date-only format on every row — reporting success with
        zero rows loaded. This saved format's own ``%m/%d/%Y`` reproduces
        that exact shape without needing a real built-in fixture.
        """
        import openpyxl

        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append(["Date", "Amount", "Description"])
        ws.append([datetime.date(2026, 7, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 7, 2), 100.00, "Salary"])
        xlsx = tmp_path / "implicit_match_date_only.xlsx"
        wb.save(xlsx)

        save_format_to_db(
            db,
            TabularFormat(
                name="implicit_date_only_fixture",
                institution_name="Test",
                file_type="excel",
                header_signature=["date", "amount", "description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%m/%d/%Y",
                number_format="us",
            ),
            actor="test",
        )

        # No format_name= and no date_format= — the format must be found
        # purely by the implicit header-signature match in Stage 3, exactly
        # like every built-in format's %m/%d/%Y-shaped date_format would be.
        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_a_saved_format_cannot_commit_a_consumed_header_row(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The structural gate must cover the branch where the flag can be set.

        This exercises the EXPLICIT-skip_rows path of `header_row_looks_like_data`
        (readers.py — a saved format's `skip_rows` lands on a row that itself
        parses as data). That path only reaches `elif matched_format:`, which
        asserts confidence="high" and commits. `--format <saved>` on a file
        whose post-skip header line is a transaction therefore imported a plan
        with one record already consumed as column names, while `import_preview`
        refuses the same plan. No caller input clears it: resolve_or_confirm
        honours an Override at every tier by design, and no column mapping
        un-consumes a header row. (A second, independent path — auto-detection
        flagging a data-like row before the header it picked — can also set
        this flag; see test_readers.py's preamble-ambiguity coverage.)
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        # Row 1 is a preamble the format skips; row 2 then becomes the header
        # and is itself a transaction.
        csv = tmp_path / "preamble_then_data.csv"
        csv.write_text(
            "Statement export\n2026-01-05,-4.50,Coffee\n2026-01-06,100.00,Payroll\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="skiprows_fixture",
                institution_name="Test",
                file_type="csv",
                delimiter=",",
                encoding="utf-8",
                header_signature=["2026-01-05", "-4.50", "Coffee"],
                field_mapping={
                    "transaction_date": "2026-01-05",
                    "amount": "-4.50",
                    "description": "Coffee",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                skip_rows=1,
            ),
            actor="test",
        )

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="skiprows_fixture",
                    save_format=False,
                ),
                refresh=False,
            )

        assert exc_info.value.outcome.reason == "header_row_consumed"

    def test_a_consumed_header_refusal_counts_as_a_revalidation_failure(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A refusal must not first record the saved format as a silent reuse.

        The guard sits on the matched_format path, so placing it after the
        metrics block counted a mastery KPI (IMPORT_KNOWN_FORMAT_REUSE_TOTAL)
        for a layout that then refused, and filed the decline under
        resolved.confidence — hardcoded "high" on that branch — while the
        envelope said low. IMPORT_REVALIDATION_FAILURE_TOTAL was declared for
        exactly this guard and went unincremented.
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.metrics.observations import MetricObservations
        from moneybin.metrics.registry import (
            IMPORT_KNOWN_FORMAT_REUSE_TOTAL,
            IMPORT_REVALIDATION_FAILURE_TOTAL,
        )
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "preamble_metrics.csv"
        csv.write_text(
            "Statement export\n2026-01-05,-4.50,Coffee\n2026-01-06,100.00,Payroll\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="skiprows_metrics",
                institution_name="Test",
                file_type="csv",
                delimiter=",",
                encoding="utf-8",
                header_signature=["2026-01-05", "-4.50", "Coffee"],
                field_mapping={
                    "transaction_date": "2026-01-05",
                    "amount": "-4.50",
                    "description": "Coffee",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                skip_rows=1,
            ),
            actor="test",
        )

        observations = MetricObservations()
        reuse_before = IMPORT_KNOWN_FORMAT_REUSE_TOTAL.labels(
            channel="tabular"
        )._value.get()  # type: ignore[reportPrivateUsage]
        fail_before = IMPORT_REVALIDATION_FAILURE_TOTAL.labels(
            channel="tabular"
        )._value.get()  # type: ignore[reportPrivateUsage]

        with pytest.raises(ImportConfirmationRequiredError):
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="skiprows_metrics",
                    save_format=False,
                ),
                refresh=False,
                emit_metrics=False,
                observations=observations,
            )
        # The disposition the real MCP caller uses on this path: it wraps the
        # channel call in `except BaseException: db.rollback();
        # observations.flush("rollback")`. Flushing "commit" here asserted
        # against a disposition no caller ever reaches on a refusal, so the
        # test stayed green while the metrics were being discarded.
        observations.flush("rollback")

        assert (
            IMPORT_REVALIDATION_FAILURE_TOTAL.labels(channel="tabular")._value.get()  # type: ignore[reportPrivateUsage]
            == fail_before + 1
        )
        # The refusal must not have been counted as a successful reuse.
        assert (
            IMPORT_KNOWN_FORMAT_REUSE_TOTAL.labels(channel="tabular")._value.get()  # type: ignore[reportPrivateUsage]
            == reuse_before
        )

    def test_no_builtin_format_sets_skip_rows(self) -> None:
        """The recovery text names only saved formats: no built-in reaches this."""
        from moneybin.extractors.tabular.formats import load_builtin_formats

        for fmt in load_builtin_formats().values():
            assert fmt.skip_rows == 0

    def test_naming_the_stale_format_again_fails_the_same_way(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Recovery: re-import without ``--format``; naming it again still fails.

        Reproduces the only reachable cause of ``header_row_consumed`` (a
        saved format's ``skip_rows`` tuned against a preamble this export no
        longer has) and proves both halves of the recovery text: dropping
        the format loads every row, and no command edits the saved format's
        ``skip_rows``, so naming it again reproduces the exact same refusal.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = _make_stale_skip_format_fixture(db, tmp_path, "stale_skip_convergence")
        service = ImportService(db)

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            service.import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="stale_skip_convergence",
                    save_format=False,
                ),
                refresh=False,
            )
        assert exc_info.value.outcome.reason == "header_row_consumed"

        result = service.import_file(
            csv,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )
        assert result.rows_loaded == 2

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            service.import_file(
                csv,
                ImportRequest(
                    account="test",
                    force=True,
                    confirm=True,
                    format_name="stale_skip_convergence",
                    save_format=False,
                ),
                refresh=False,
            )
        assert exc_info.value.outcome.reason == "header_row_consumed"

    def test_deleting_the_stale_format_also_recovers_every_row(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Recovery: delete the stale saved format, then re-import.

        Uses the same service call CLI ``import formats delete`` and MCP
        ``import_revert`` both use.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = _make_stale_skip_format_fixture(db, tmp_path, "stale_skip_delete")
        service = ImportService(db)

        with pytest.raises(ImportConfirmationRequiredError):
            service.import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="stale_skip_delete",
                    save_format=False,
                ),
                refresh=False,
            )

        service.delete_saved_format_confirmed(
            "stale_skip_delete", actor="test", verify=lambda live: None
        )
        with pytest.raises(ValueError, match="Unknown format 'stale_skip_delete'"):
            service.import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="stale_skip_delete",
                    save_format=False,
                ),
                refresh=False,
            )

        result = service.import_file(
            csv,
            ImportRequest(new_account="test", confirm=True, save_format=False),
            refresh=False,
        )

        assert result.rows_loaded == 2

    def test_the_retry_keeps_the_worksheet_the_stale_format_selected(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The printed retry must not silently read a different worksheet.

        Dropping ``--format`` is the whole recovery, but the format carries
        the ``sheet`` alongside the ``skip_rows`` being escaped. With the
        sheet gone the reader auto-selects the LARGEST worksheet, so a
        workbook whose largest sheet also has compatible headers imports that
        sheet instead — no error, and nothing in the output saying so. The
        larger ``Archive`` sheet here is exactly that trap.

        Asserts the sheet survives onto the retry the service hands the
        surfaces, and that the format itself does not (re-naming it would
        reproduce the refusal being recovered from).
        """
        import openpyxl

        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        statement = wb.active
        assert statement is not None
        statement.title = "Statement"
        statement.append(["Date", "Amount", "Description"])
        statement.append(["2026-01-05", -4.50, "Coffee"])
        statement.append(["2026-01-06", 100.00, "Payroll"])
        # Same headers, more rows — what the reader would auto-select.
        archive = wb.create_sheet("Archive")
        archive.append(["Date", "Amount", "Description"])
        for day in range(10, 20):
            archive.append([f"2025-01-{day}", -1.00, "Old"])
        xlsx = tmp_path / "two_sheets.xlsx"
        wb.save(xlsx)

        save_format_to_db(
            db,
            TabularFormat(
                name="stale_skip_sheet",
                institution_name="Test",
                file_type="excel",
                header_signature=["date", "amount", "description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="us",
                sheet="Statement",
                skip_rows=1,
            ),
            actor="test",
        )

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                xlsx,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="stale_skip_sheet",
                    save_format=False,
                ),
                refresh=False,
            )

        outcome = exc_info.value.outcome
        assert outcome.reason == "header_row_consumed"
        retry = outcome.retry_read_options
        assert retry is not None
        # The caller passed no --sheet; this value can only have come from the
        # format. Dropping it is the defect this test exists to catch.
        assert retry.sheet == "Statement"
        assert retry.format_name is None
        assert "--sheet Statement" in " ".join(retry.cli_args())

    def test_the_retry_keeps_the_number_format_the_stale_format_declared(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The printed retry must not silently re-detect the number format.

        Every other fixture in this module uses ``number_format="us"`` — the
        default a dropped override also falls back to — so a retry that
        carried nothing at all for this field still looked correct. A format
        declaring a non-default convention (``european``: comma decimal,
        no caller ``--number-format``) exposes the gap: the retry must carry
        the format's *own* value, not silently omit it and let the next read
        auto-detect (and potentially misread decimal separators).
        """
        from moneybin.extractors.tabular.formats import TabularFormat, save_format_to_db
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        # Semicolon-delimited so a European comma decimal in Amount doesn't
        # also read as a field separator.
        csv = tmp_path / "stale_skip_number_format.csv"
        csv.write_text(
            "Date;Amount;Description\n"
            "2026-01-05;-4,50;Coffee\n"
            "2026-01-06;100,00;Payroll\n",
            encoding="utf-8",
        )
        save_format_to_db(
            db,
            TabularFormat(
                name="stale_skip_number_format",
                institution_name="Test",
                file_type="csv",
                delimiter=";",
                encoding="utf-8",
                header_signature=["date", "amount", "description"],
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
                number_format="european",
                skip_rows=1,
            ),
            actor="test",
        )

        with pytest.raises(ImportConfirmationRequiredError) as exc_info:
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=True,
                    format_name="stale_skip_number_format",
                    save_format=False,
                ),
                refresh=False,
            )

        outcome = exc_info.value.outcome
        assert outcome.reason == "header_row_consumed"
        retry = outcome.retry_read_options
        assert retry is not None
        # The caller passed no --number-format; this value can only have come
        # from the format. Dropping it is the defect this test exists to catch.
        assert retry.number_format == "european"
        assert retry.format_name is None
        assert "--number-format european" in " ".join(retry.cli_args())

    def test_an_override_cannot_resolve_an_unreadable_date_column(
        self, db: Database
    ) -> None:
        """The unreadable-date gate must sit ahead of resolve_or_confirm.

        An Override short-circuits resolve_or_confirm at *every* tier, including
        low, so a gate placed inside it would never see this case: a mapping
        correction that does not fix the date column would still load zero rows.
        map_columns applies overrides before detecting the format, so a genuine
        correction clears this on its own.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=undated,
        ):
            with pytest.raises(ImportConfirmationRequiredError):
                ImportService(db).import_file(
                    _STANDARD_CSV,
                    ImportRequest(
                        new_account="test", overrides={"description": "Description"}
                    ),
                    refresh=False,
                )

    def test_an_explicit_date_format_recovers_a_layout_the_detector_cannot_read(
        self, db: Database, tmp_path: Path
    ) -> None:
        """--date-format is the documented escape hatch; the gate must not eat it.

        Regression: the unreadable-date gate raised before import_file applied
        date_format_override, so `moneybin import files <file> --confirm
        --date-format %Y%m%d` refused a file that imported before this PR.
        %Y%m%d is genuinely absent from _DATE_FORMATS, so the override is the
        only way such a file gets in at all. (`--date-format` lives on `import
        files`; `import confirm` does not take one.)
        """
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "compact-dates.csv"
        csv.write_text(
            "Date,Description,Amount\n20260105,Coffee,-4.50\n20260212,Deposit,100.00\n"
        )
        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=undated,
        ):
            result = ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    date_format="%Y%m%d",
                ),
                refresh=False,
            )
        assert result.import_id is not None

    def test_declared_date_format_resolves_a_headerless_native_date_xlsx(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Codex P2 (round 18): an override must not blind detection itself.

        Unlike the CSV test above (which mocks map_columns to isolate the
        LATER validation stage), this drives the REAL detection engine on
        first contact -- no matched_format, no reviewed_plan, generated
        column names (content-only mapping). Regression:
        normalize_excel_date_columns_for_detection renders the detection
        copy's native midnight cells into the caller's override format, but
        detect_date_format's _DATE_FORMATS is date-only with no %Y%m%d
        entry -- so the rendered column became undetectable, transaction_date
        went missing entirely, and the compact "20260105" text could even
        score as an amount downstream (a low-confidence refusal, not the
        clean import this file deserves). Passing the declared format into
        map_columns/detect_date_format (scored FIRST, ahead of the fixed
        candidate list) fixes this without touching the detection copy's
        own render.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        # No header row -- generated column names, content-only mapping.
        ws.append([datetime.date(2026, 1, 1), -4.50, "Coffee"])
        ws.append([datetime.date(2026, 1, 2), 100.00, "Salary"])
        ws.append([datetime.date(2026, 1, 3), -20.00, "Groceries"])
        xlsx = tmp_path / "headerless_native_dates_compact.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%Y%m%d",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 3

    def test_declared_date_format_still_resolves_a_mixed_native_and_text_column(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The fix must not regress the case the override-render was protecting.

        A column mixing native Excel date cells with a pre-existing TEXT
        cell already in the override's format (e.g. a re-saved workbook)
        needs the detection copy actually rendered into that format --
        otherwise the native cells go ISO while the text cell stays in its
        original format, and detect_date_format's uniform-parse-rate check
        fails the whole column. Probed on round 18: an "always render ISO"
        fix broke exactly this case, which is why the render stayed as-is
        and only detect_date_format/map_columns learned the declaration.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append([datetime.date(2026, 1, 1), -4.50, "Coffee"])
        # Pre-existing text cell, already in the override's own format.
        ws.append(["01/15/2026", 100.00, "Salary"])
        ws.append([datetime.date(2026, 1, 3), -20.00, "Groceries"])
        xlsx = tmp_path / "headerless_mixed_native_and_text_dates.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%m/%d/%Y",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 3

    def test_headerless_csv_declared_date_format_keeps_first_row(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A caller-declared date format outside ``_DATE_FORMATS`` closes #604.

        ``_looks_like_data_row`` only recognized a date via the built-in
        ``_DATE_FORMATS`` list, so a genuinely headerless file whose dates use
        a format outside it (``%Y%m%d``) had no row that read as data —
        header detection fell back to eating row 0 as a header, dropping the
        first transaction with no way to recover it. Threading
        ``date_format`` into header/headerless classification itself (not
        just the later column-mapping stage #591 already covers) fixes this.
        """
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "headerless_yyyymmdd.csv"
        csv.write_text(
            "20260105,42.50,Coffee\n20260106,10.00,Tea\n20260107,-20.00,Groceries\n",
            encoding="utf-8",
        )

        result = ImportService(db).import_file(
            csv,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%Y%m%d",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 3

    def test_headerless_excel_declared_date_format_keeps_first_row(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Excel mirrors the CSV fix (#604) for a plain-number compact date.

        ``_excel_cell_text`` only normalizes ``datetime``/``date`` objects to
        ISO for the classification sample, so a compact date written as a
        plain number (``20260105``, not a native Excel date cell) reaches
        header detection as literal text outside ``_DATE_FORMATS`` — the
        same gap as the CSV case, on the Excel reader's own sampling path.
        """
        import openpyxl

        from moneybin.services.import_service import ImportService

        wb = openpyxl.Workbook()
        ws = wb.active
        assert ws is not None
        ws.append([20260105, -4.50, "Coffee"])
        ws.append([20260106, 100.00, "Salary"])
        ws.append([20260107, -20.00, "Groceries"])
        xlsx = tmp_path / "headerless_yyyymmdd.xlsx"
        wb.save(xlsx)

        result = ImportService(db).import_file(
            xlsx,
            ImportRequest(
                new_account="test",
                confirm=True,
                save_format=False,
                date_format="%Y%m%d",
            ),
            refresh=False,
        )

        assert result.rows_loaded == 3

    def test_a_dirty_prefix_does_not_refuse_a_file_the_format_reads(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The gate must read the column, not collect_samples' 20-row head.

        A sample answers "what does this look like"; this gate answers "does
        this format read the column". Validating the head made a run of
        malformed leading values refuse a file whose remaining rows parse
        fine — and the transform would have imported them, counting the bad
        ones in rows_rejected.
        """
        from moneybin.services.import_service import ImportService

        rows = ["Date,Description,Amount"]
        rows += [f"not-a-date,Row{i},-1.00" for i in range(11)]
        rows += [f"2026010{i % 9 + 1},Row{i},-2.00" for i in range(200)]
        csv = tmp_path / "dirty_prefix.csv"
        csv.write_text("\n".join(rows) + "\n", encoding="utf-8")

        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=undated,
        ):
            result = ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    date_format="%Y%m%d",
                ),
                refresh=False,
            )

        assert result.import_id is not None

    def test_a_refused_date_override_records_no_success_metrics(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A refusal must not leave a confirmation on the dashboards.

        The gate sat below the success counters, and on the CLI path
        `observations` is None — so those mutations apply immediately and no
        rollback undoes them. A refused import reported an accepted or
        overridden confirmation that never loaded anything.
        """
        from moneybin.errors import UserError
        from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "compact.csv"
        csv.write_text(
            "Date,Description,Amount\n20260105,Coffee,-4.50\n20260212,Rent,-9.00\n",
            encoding="utf-8",
        )
        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        before = {
            outcome: IMPORT_CONFIRMATIONS_TOTAL.labels(
                channel="tabular", tier="medium", outcome=outcome
            )._value.get()  # type: ignore[reportPrivateUsage]
            for outcome in ("accepted", "overridden")
        }

        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=undated,
            ),
            pytest.raises(UserError),
        ):
            # CLI shape: no observations buffer, so counters apply immediately.
            ImportService(db).import_file(
                csv,
                ImportRequest(new_account="test", confirm=True, date_format="%d/%m/%Y"),
                refresh=False,
            )

        for outcome, prior in before.items():
            assert (
                IMPORT_CONFIRMATIONS_TOTAL.labels(
                    channel="tabular", tier="medium", outcome=outcome
                )._value.get()  # type: ignore[reportPrivateUsage]
                == prior
            ), outcome

    def test_an_ambiguous_header_refusal_does_not_also_record_overridden(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A header-position refusal must not double-count as "overridden".

        Codex finding, the same class as
        test_a_refused_date_override_records_no_success_metrics above: for a
        first-contact ambiguous file submitted with an unrelated --mapping
        override but no --confirm, resolve_or_confirm's own gate accepted
        the override (recording "overridden") before the later
        header_position_ambiguous gate declined the same call — one refused
        import counted as both "overridden" and "declined", poisoning the
        confirmation counters used to calibrate self-accept policy. Fixed by
        running the header-position gate before resolve_or_confirm's
        resolution-outcome counters, not just before the header gate's own
        counter.
        """
        from moneybin.metrics.registry import IMPORT_CONFIRMATIONS_TOTAL
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "data_before_header.csv"
        csv.write_text(
            "2026-01-01,42.50,Coffee\n"
            "2026-01-02,10.00,Tea\n"
            "Date,Amount,Description\n"
            "2026-01-03,5.00,Snack\n",
            encoding="utf-8",
        )

        # This fixture's mapping (Date/Amount/Description, all required
        # fields present) detects at "high" confidence — the header
        # ambiguity is an independent axis from mapping quality, and the
        # "declined" counter this gate records is labeled with that same
        # mapping-confidence tier (matching the pre-fix code this replaces,
        # which also labeled its "declined" counter from the mapping tier,
        # not a hardcoded "low" — the gate's own *proposed* confidence in
        # its raised ConfirmationRequired is hardcoded low, but that is a
        # different field from this counter's tier label).
        before = {
            outcome: IMPORT_CONFIRMATIONS_TOTAL.labels(
                channel="tabular", tier="high", outcome=outcome
            )._value.get()  # type: ignore[reportPrivateUsage]
            for outcome in ("overridden", "accepted", "declined")
        }

        with pytest.raises(ImportConfirmationRequiredError):
            # CLI shape: no observations buffer, so counters apply
            # immediately and a rollback cannot undo a premature increment.
            ImportService(db).import_file(
                csv,
                ImportRequest(
                    new_account="test",
                    confirm=False,
                    overrides={"description": "Description"},
                    save_format=False,
                ),
                refresh=False,
            )

        for outcome in ("overridden", "accepted"):
            assert (
                IMPORT_CONFIRMATIONS_TOTAL.labels(
                    channel="tabular", tier="high", outcome=outcome
                )._value.get()  # type: ignore[reportPrivateUsage]
                == before[outcome]
            ), outcome
        assert (
            IMPORT_CONFIRMATIONS_TOTAL.labels(
                channel="tabular", tier="high", outcome="declined"
            )._value.get()  # type: ignore[reportPrivateUsage]
            == before["declined"] + 1
        )

    def test_a_date_format_override_that_cannot_read_the_column_is_refused(
        self, db: Database, tmp_path: Path
    ) -> None:
        """Honouring the override must not reopen the zero-row hole behind it.

        Skipping the gate whenever date_format_override is set would let a wrong
        format through to the loader, which drops every row and reports success
        — the same silent failure from the other side. The override is held to
        the parse bar the detector applies to its own candidates.
        """
        from moneybin import error_codes
        from moneybin.errors import UserError
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "compact-dates.csv"
        csv.write_text(
            "Date,Description,Amount\n20260105,Coffee,-4.50\n20260212,Deposit,100.00\n"
        )
        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=undated,
        ):
            with pytest.raises(UserError) as exc_info:
                ImportService(db).import_file(
                    csv,
                    ImportRequest(
                        new_account="test", confirm=True, date_format="%d/%m/%Y"
                    ),
                    refresh=False,
                )
        assert exc_info.value.code == error_codes.IMPORT_INVALID_DATE_FORMAT

    def test_a_date_format_override_is_validated_when_a_known_format_matched(
        self, db: Database
    ) -> None:
        """The parse check must not live in the first-contact branch alone.

        Regression: validation sat inside the no-matched-format branch, but the
        override is honored for *every* branch by the dataclasses.replace that
        rebuilds ResolvedMapping. tiller.csv's headers match the built-in
        `tiller` format, so a bare `moneybin import files <file> --confirm
        --date-format %Y%m%d` — no --format flag needed — skipped the check
        entirely and carried an unreadable format into the transform, which
        dropped every row while the import reported success.
        """
        from moneybin import error_codes
        from moneybin.errors import UserError
        from moneybin.services.import_service import ImportService

        with pytest.raises(UserError) as exc_info:
            ImportService(db).import_file(
                _TILLER_CSV,
                ImportRequest(new_account="test", confirm=True, date_format="%Y%m%d"),
                refresh=False,
            )
        assert exc_info.value.code == error_codes.IMPORT_INVALID_DATE_FORMAT

    def test_a_buffered_successful_detection_reaches_the_histogram(
        self, db: Database, tmp_path: Path
    ) -> None:
        """The other half of "all detections" — successes, not just refusals.

        Tagging the observation `rollback` fixed the refusal path and broke
        this one: a buffered caller flushes "commit" on success, and flush()
        discards every item whose disposition does not match. That moved the
        bias from "successes only" to "failures only" rather than removing it.
        """
        from moneybin.metrics.observations import MetricObservations
        from moneybin.metrics.registry import IMPORT_DETECTION_SCORE
        from moneybin.services.import_service import ImportService

        csv = tmp_path / "clean.csv"
        csv.write_text(
            "Date,Description,Amount\n"
            "2026-01-05,Coffee,-4.50\n"
            "2026-01-06,Payroll,100.00\n",
            encoding="utf-8",
        )
        observations = MetricObservations()
        before = IMPORT_DETECTION_SCORE._sum.get()  # type: ignore[reportPrivateUsage]

        result = ImportService(db).import_file(
            csv,
            ImportRequest(
                new_account="test",
                account_bindings=_BIND_TEST_ACCOUNT,
                confirm=True,
                save_format=False,
            ),
            refresh=False,
            emit_metrics=False,
            observations=observations,
        )
        observations.flush("commit")

        assert result.import_id is not None
        after = IMPORT_DETECTION_SCORE._sum.get()  # type: ignore[reportPrivateUsage]
        assert after > before, "a successful detection never reached the histogram"

    def test_an_unreadable_date_still_reaches_the_calibration_histogram(
        self, db: Database
    ) -> None:
        """The refusal must not drop its score from IMPORT_DETECTION_SCORE.

        The histogram is the primary calibration signal for the confidence
        bands. An early exit that records the declined confirmation but skips
        the observation biases every future threshold toward layouts that
        happened to succeed.
        """
        from moneybin.metrics.observations import MetricObservations
        from moneybin.metrics.registry import IMPORT_DETECTION_SCORE
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        undated = _make_mapping_result(
            score=0.75, confidence="medium", date_format=None
        )
        observations = MetricObservations()
        before = IMPORT_DETECTION_SCORE._sum.get()  # type: ignore[reportPrivateUsage]
        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=undated,
            ),
            pytest.raises(ImportConfirmationRequiredError),
        ):
            ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(new_account="test", confirm=True),
                refresh=False,
                emit_metrics=False,
                observations=observations,
            )

        # The disposition the real MCP caller uses on this path: it wraps the
        # channel call in `except BaseException: db.rollback();
        # observations.flush("rollback")`. Flushing "commit" here asserted
        # against a disposition no caller ever reaches on a refusal, so the
        # test stayed green while the metrics were being discarded.
        observations.flush("rollback")
        assert (
            IMPORT_DETECTION_SCORE._sum.get()  # type: ignore[reportPrivateUsage]
            == before + 0.75
        )

    def test_partial_mapping_override_loads(self, db: Database) -> None:
        """overrides= acts as Override signal; partial-merge resolves -> data loads."""
        from moneybin.services.import_service import ImportService

        med_result = _make_mapping_result(score=0.75, confidence="medium")
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=med_result,
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    overrides={"description": "Description"},
                ),
                refresh=False,
            )
        assert result.import_id is not None

    def test_split_debit_credit_passes_required_fields_validation(
        self, db: Database
    ) -> None:
        """Layouts with debit_amount + credit_amount (no single 'amount') must validate.

        score_mapping treats debit_amount + credit_amount as satisfying the
        amount requirement (returns score=1.0), so _import_tabular must pass
        the matching required_fields tuple to resolve_or_confirm instead of
        the literal ('transaction_date', 'amount', 'description') — otherwise
        the validator rejects the mapping the scorer just blessed.
        """
        from moneybin.services.import_service import ImportService

        # citi_credit.csv: Status,Date,Description,Debit,Credit,Member Name
        # (dates are "01/05/2026"-shaped — date_format must match the real
        # fixture now that _validate_date_format_override always checks the
        # resolved format against the actual column, not just a fresh
        # caller-supplied override.)
        split_result = _make_mapping_result(
            score=1.0,
            confidence="high",
            date_format="%m/%d/%Y",
            field_mapping={
                "transaction_date": "Date",
                "debit_amount": "Debit",
                "credit_amount": "Credit",
                "description": "Description",
            },
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=split_result,
        ):
            result = ImportService(db).import_file(
                _CITI_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                ),
                refresh=False,
            )
        assert result.import_id is not None

    def test_sign_convention_warning_still_present(
        self,
        db: Database,
        caplog: LogCaptureFixture,
    ) -> None:
        """Sign-convention record still fires when sign is ambiguous (confirm=True path).

        Downgraded from WARNING to INFO: `result.sign_assumed` is now the
        user-facing notice (the CLI renders it), so this is a file-log record,
        not a second console warning duplicating that fact.
        """
        from moneybin.services.import_service import ImportService

        high_ambig = _make_mapping_result(
            score=0.95, confidence="high", sign_needs_confirmation=True
        )
        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=high_ambig,
            ),
            caplog.at_level("INFO"),
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                ),
                refresh=False,
            )
        assert (
            "sign convention" in caplog.text.lower()
            or "ambiguous" in caplog.text.lower()
        )
        assert result.sign_assumed == "negative_is_expense"

    def test_agent_cannot_confirm_an_inferred_credit_card_inversion(
        self, db: Database
    ) -> None:
        """A generic MCP accept signal cannot ratify a whole-ledger flip."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
            SignConventionProposal,
        )
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
            sign_evidence_header="Transaction Credit",
        )
        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=inverted,
            ),
            pytest.raises(ImportConfirmationRequiredError) as exc,
        ):
            ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(new_account="test", confirm=True),
                refresh=False,
                actor_kind="agent",
            )

        assert exc.value.outcome.channel == "tabular"
        assert exc.value.outcome.reason == "sign_convention"
        from moneybin.services.import_confirmation import confirmation_payload_dict

        assert confirmation_payload_dict(exc.value.outcome)["sign_evidence"] == [
            "Transaction Credit"
        ]
        assert isinstance(exc.value.outcome.proposed, SignConventionProposal)
        assert exc.value.outcome.proposed.sign_convention == "negative_is_income"
        rows = db.execute("SELECT COUNT(*) FROM raw.tabular_transactions").fetchone()
        assert rows is not None and rows[0] == 0

    def test_mapping_accept_does_not_confirm_an_inferred_credit_card_inversion(
        self, db: Database
    ) -> None:
        """The mapping accept signal cannot silently ratify the sign flip."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=inverted,
            ),
            pytest.raises(ImportConfirmationRequiredError) as exc,
        ):
            ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(new_account="test", confirm=True),
                refresh=False,
            )

        assert exc.value.outcome.reason == "sign_convention"

    def test_tabular_card_requires_mapping_then_sign_confirmation(
        self, db: Database
    ) -> None:
        """The real three-step retry flow keeps the two decisions separate."""
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        service = ImportService(db)
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=inverted,
        ):
            with pytest.raises(ImportConfirmationRequiredError) as mapping:
                service.import_file(
                    _STANDARD_CSV, ImportRequest(new_account="test"), refresh=False
                )
            with pytest.raises(ImportConfirmationRequiredError) as sign:
                service.import_file(
                    _STANDARD_CSV,
                    ImportRequest(new_account="test", confirm=True),
                    refresh=False,
                )
            result = service.import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    human_sign_confirmation=True,
                ),
                refresh=False,
            )

        assert mapping.value.outcome.reason == "unknown_layout"
        assert sign.value.outcome.reason == "sign_convention"
        assert result.import_id is not None

    def test_human_can_confirm_an_inferred_credit_card_inversion(
        self, db: Database
    ) -> None:
        """A separate human sign confirmation permits the already-accepted mapping."""
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=inverted,
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    human_sign_confirmation=True,
                ),
                refresh=False,
            )

        assert result.import_id is not None

    def test_inferred_sign_proposal_metric_is_buffered(
        self,
        db: Database,
    ) -> None:
        from moneybin.metrics.observations import MetricObservations
        from moneybin.metrics.registry import TABULAR_SIGN_GATE_TOTAL
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        observations = MetricObservations()
        metric = TABULAR_SIGN_GATE_TOTAL.labels(outcome="proposed")
        before = metric._value.get()  # type: ignore[reportPrivateUsage]
        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=inverted,
            ),
            pytest.raises(ImportConfirmationRequiredError),
        ):
            ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(new_account="test", confirm=True),
                refresh=False,
                emit_metrics=False,
                observations=observations,
            )

        assert metric._value.get() == before  # type: ignore[reportPrivateUsage]
        observations.flush("rollback")
        assert metric._value.get() == before + 1  # type: ignore[reportPrivateUsage]

    def test_explicit_sign_override_loads_and_records_gate_metric(
        self, db: Database
    ) -> None:
        """A CLI-level explicit sign choice bypasses the inferred-sign proposal."""
        from moneybin.metrics.registry import TABULAR_SIGN_GATE_TOTAL
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        before = TABULAR_SIGN_GATE_TOTAL.labels(outcome="overridden")._value.get()  # type: ignore[reportPrivateUsage]
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=inverted,
        ):
            result = ImportService(db).import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    sign="negative_is_expense",
                ),
                refresh=False,
            )

        assert result.import_id is not None
        assert (
            TABULAR_SIGN_GATE_TOTAL.labels(outcome="overridden")._value.get()  # type: ignore[reportPrivateUsage]  # testing prometheus internals
            == before + 1
        )

    def test_single_amount_mapping_rejects_split_sign_before_batch(
        self, db: Database, tmp_path: Path
    ) -> None:
        """A split override cannot reach a transform that only has ``amount``."""
        from moneybin.errors import UserError
        from moneybin.services.import_service import ImportService

        csv_file = tmp_path / "single.csv"
        csv_file.write_text(
            "Date,Description,Amount\n2026-01-05,Coffee,-4.75\n",
            encoding="utf-8",
        )
        single_result = _make_mapping_result(score=1.0, confidence="high")

        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=single_result,
            ),
            pytest.raises(UserError, match="single amount column") as exc,
        ):
            ImportService(db).import_file(
                csv_file,
                ImportRequest(
                    new_account="acct-single",
                    confirm=True,
                    sign="split_debit_credit",
                    save_format=False,
                ),
                refresh=False,
            )

        assert exc.value.code == "import_invalid_sign_convention"
        assert "--sign negative_is_expense" in exc.value.message
        log_rows = db.execute("SELECT COUNT(*) FROM app.import_log").fetchone()
        assert log_rows is not None and log_rows[0] == 0

    @pytest.mark.parametrize("sign", ["negative_is_expense", "negative_is_income"])
    def test_split_mapping_rejects_single_sign_before_batch(
        self, db: Database, tmp_path: Path, sign: str
    ) -> None:
        """Single-column conventions cannot finalize a split mapping as rejected."""
        from moneybin.errors import UserError
        from moneybin.services.import_service import ImportService

        csv_file = tmp_path / "split.csv"
        csv_file.write_text(
            "Date,Description,Debit,Credit\n2026-01-05,Coffee,4.75,\n",
            encoding="utf-8",
        )
        split_result = _make_mapping_result(
            score=1.0,
            confidence="high",
            field_mapping={
                "transaction_date": "Date",
                "debit_amount": "Debit",
                "credit_amount": "Credit",
                "description": "Description",
            },
            sign_convention="split_debit_credit",
        )

        with (
            patch(
                "moneybin.extractors.tabular.column_mapper.map_columns",
                return_value=split_result,
            ),
            pytest.raises(UserError, match="debit/credit pair") as exc,
        ):
            ImportService(db).import_file(
                csv_file,
                ImportRequest(
                    new_account="acct-split", confirm=True, sign=sign, save_format=False
                ),
                refresh=False,
            )

        assert exc.value.code == "import_invalid_sign_convention"
        assert "--sign split_debit_credit" in exc.value.message
        log_rows = db.execute("SELECT COUNT(*) FROM app.import_log").fetchone()
        assert log_rows is not None and log_rows[0] == 0

    @pytest.mark.parametrize(
        ("columns", "row", "mapping", "sign"),
        [
            (
                "Date,Description,Amount",
                "2026-01-05,Coffee,-4.75",
                {
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                "negative_is_expense",
            ),
            (
                "Date,Description,Amount",
                "2026-01-05,Coffee,4.75",
                {
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                "negative_is_income",
            ),
            (
                "Date,Description,Debit,Credit",
                "2026-01-05,Coffee,4.75,",
                {
                    "transaction_date": "Date",
                    "debit_amount": "Debit",
                    "credit_amount": "Credit",
                    "description": "Description",
                },
                "split_debit_credit",
            ),
        ],
    )
    def test_explicit_sign_matching_mapping_shape_loads(
        self,
        db: Database,
        tmp_path: Path,
        columns: str,
        row: str,
        mapping: dict[str, str],
        sign: str,
    ) -> None:
        """Every explicit convention still loads when its required columns exist."""
        from moneybin.services.import_service import ImportService

        csv_file = tmp_path / "matching.csv"
        csv_file.write_text(f"{columns}\n{row}\n", encoding="utf-8")
        mapping_result = _make_mapping_result(
            score=1.0,
            confidence="high",
            field_mapping=mapping,
            sign_convention=sign,
        )

        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=mapping_result,
        ):
            result = ImportService(db).import_file(
                csv_file,
                ImportRequest(
                    new_account="Matching", confirm=True, sign=sign, save_format=False
                ),
                refresh=False,
            )

        assert result.rows_loaded == 1
        log_row = db.execute(
            "SELECT status, rows_imported, rows_rejected FROM app.import_log "
            "WHERE import_id = ?",
            [result.import_id],
        ).fetchone()
        assert log_row == ("complete", 1, 0)

    def test_confirmed_credit_card_format_replays_without_confirmation(
        self, db: Database
    ) -> None:
        """A human-confirmed format is trusted on each later statement."""
        from moneybin.services.import_service import ImportService

        inverted = _make_mapping_result(
            score=0.95,
            confidence="high",
            sign_convention="negative_is_income",
            sign_needs_confirmation=True,
        )
        service = ImportService(db)
        with patch(
            "moneybin.extractors.tabular.column_mapper.map_columns",
            return_value=inverted,
        ):
            first = service.import_file(
                _STANDARD_CSV,
                ImportRequest(
                    new_account="test",
                    account_bindings=_BIND_TEST_ACCOUNT,
                    confirm=True,
                    human_sign_confirmation=True,
                ),
                refresh=False,
            )

        replay = service.import_file(
            _STANDARD_CSV, ImportRequest(account="test", force=True), refresh=False
        )

        assert first.import_id is not None
        assert replay.import_id is not None


def test_pinned_reimport_without_a_name_keeps_the_same_native_key(
    db: Database, tmp_path: Path
) -> None:
    """A pinned account's native key must survive the export growing by a row.

    ``--account`` and ``--new-account`` are independent flags, so a pin with
    no name is a documented invocation. Deriving that import's native key from
    the file's bytes rotates it every time a recurring export grows, and
    ``account_id`` is folded into ``transaction_id``, so every already-imported
    row re-keys and survives the ``(transaction_id, account_id)`` dedup a second
    time. The pin already names the account -- reuse the key it resolved to.
    """
    from moneybin.services.import_service import ImportService

    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "  # test input, not executing user SQL
        "(account_id, account_type, institution_name, source_type) "
        "VALUES ('acct_pinned01', 'CHECKING', 'Bank', 'csv')"
    )
    link_dim_accounts(db)

    header = "Date,Description,Amount,Balance\n"
    first = "2026-01-05,GROCERY STORE PURCHASE,-52.30,3947.70\n"
    export = tmp_path / "export.csv"
    export.write_text(header + first)
    import_answering_gate(
        ImportService(db),
        export,
        ImportRequest(account="acct_pinned01", confirm=True),
        refresh=False,
    )
    keys_first = db.execute(
        "SELECT DISTINCT source_account_key FROM raw.tabular_transactions "  # test input, not executing user SQL
        "WHERE source_file = ?",
        [str(export)],
    ).fetchall()

    # The same recurring export, one new row appended.
    export.write_text(
        header + first + "2026-01-06,DIRECT DEPOSIT PAYROLL,2500.00,6447.70\n"
    )
    import_answering_gate(
        ImportService(db),
        export,
        ImportRequest(account="acct_pinned01", confirm=True, force=True),
        refresh=False,
    )

    keys_second = db.execute(
        "SELECT DISTINCT source_account_key FROM raw.tabular_transactions "  # test input, not executing user SQL
        "WHERE source_file = ?",
        [str(export)],
    ).fetchall()
    assert keys_second == keys_first, (
        f"the grown export re-keyed the account: {keys_first} -> {keys_second}"
    )
    repeated = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions "  # test input, not executing user SQL
        "WHERE source_file = ? AND amount = -52.30",
        [str(export)],
    ).fetchone()
    assert repeated is not None and repeated[0] == 1, (
        "the row present in both exports was stored twice"
    )


def _pin_link(
    db: Database,
    *,
    link_id: str,
    account_id: str,
    ref_value: str,
    source_type: str = "csv",
    source_origin: str = "monarch",
) -> None:
    from moneybin.repositories.account_links_repo import AccountLinksRepo

    AccountLinksRepo(db).insert(
        link_id=link_id,
        account_id=account_id,
        ref_kind="source_native",
        ref_value=ref_value,
        source_type=source_type,
        source_origin=source_origin,
        decided_by="user",
        actor="cli",
    )


def _pinned_key(db: Database, tmp_path: Path, account_id: str) -> str:
    from moneybin.services.account_resolver import AccountResolver
    from moneybin.services.import_service import ImportService

    export = tmp_path / "export.csv"
    export.write_text("Date,Description,Amount\n2026-01-05,COFFEE,-4.75\n")
    return ImportService(db)._pinned_native_key(  # pyright: ignore[reportPrivateUsage]  # drives the helper under test directly
        resolver=AccountResolver(db, actor="test"),
        account_id=account_id,
        file_path=export,
        source_bytes=None,
        source_type="csv",
        source_origin="monarch",
    )


def test_pinned_native_key_reuses_the_accounts_existing_key(
    db: Database, tmp_path: Path
) -> None:
    """The whole point: a later pinned import lands on the same key as the first."""
    _pin_link(db, link_id="lnk_a", account_id="acct_x", ref_value="statement-9f2c1234")
    assert _pinned_key(db, tmp_path, "acct_x") == "statement-9f2c1234"


def test_pinned_native_key_ignores_a_pre_fix_self_map(
    db: Database, tmp_path: Path
) -> None:
    """A ``ref_value == account_id`` link is residue, not a key to adopt.

    That row IS the defect this change removes — the canonical id sitting in the
    source-key column. Reusing it would write the canonical id straight back
    into ``raw`` for this import, on exactly the call shape being fixed.
    """
    _pin_link(db, link_id="lnk_self", account_id="acct_x", ref_value="acct_x")
    key = _pinned_key(db, tmp_path, "acct_x")
    assert key != "acct_x", "reused a pre-fix self-map and rewrote the canonical id"
    assert key.startswith("export-"), key


def test_pinned_native_key_refuses_when_the_account_has_several_keys(
    db: Database, tmp_path: Path
) -> None:
    """Two keys for one source is ambiguous; picking one would bind silently.

    Reachable after a merge, which can leave an account holding both sides'
    native keys for the same source.
    """
    _pin_link(db, link_id="lnk_a", account_id="acct_x", ref_value="statement-aaa")
    _pin_link(db, link_id="lnk_b", account_id="acct_x", ref_value="statement-bbb")
    with pytest.raises(UserError, match="cannot tell which one"):
        _pinned_key(db, tmp_path, "acct_x")


def test_pinned_native_key_falls_back_on_the_first_import(
    db: Database, tmp_path: Path
) -> None:
    """No key yet — derive one from content; every later pinned import finds it."""
    key = _pinned_key(db, tmp_path, "acct_never_seen")
    assert key.startswith("export-"), key


def test_pinned_native_key_keeps_a_key_that_collides_with_another_account_id(
    db: Database, tmp_path: Path
) -> None:
    """Residue is a self-map, not "this string is an id somewhere".

    A membership test over the whole ``account_id`` column classifies an
    account's legitimate native key as residue the moment some unrelated
    account happens to be minted under that same string. Dropping it sends the
    pin back to the content key, which rotates the next time the export grows
    a row — re-keying every transaction already imported and double-counting
    the overlap, the exact failure this key-reuse exists to prevent.
    """
    _pin_link(db, link_id="lnk_owner", account_id="acct_x", ref_value="acct_zzz")
    # An unrelated account minted as acct_zzz, holding a native key of its own.
    _pin_link(db, link_id="lnk_other", account_id="acct_zzz", ref_value="statement-1")

    assert _pinned_key(db, tmp_path, "acct_x") == "acct_zzz"


def test_pinned_native_key_ignores_a_self_map_carried_over_by_a_merge(
    db: Database, tmp_path: Path
) -> None:
    """A merge moves a self-map onto the winner, where it no longer looks like one.

    ``repoint`` keeps ``ref_value`` and changes ``account_id``, so the losing
    account's own pre-fix canonical id ends up filed under the winner. Compared
    only against the id being pinned it reads as an ordinary native key — and
    adopting it writes a canonical id straight back into the source-key column.
    """
    from moneybin.repositories.account_links_repo import AccountLinksRepo

    repo = AccountLinksRepo(db)
    # The losing account's pre-fix self-map.
    _pin_link(db, link_id="lnk_merged", account_id="acct_aaa", ref_value="acct_aaa")
    # The merge: same ref, now owned by the winner.
    repo.repoint(
        link_id="lnk_merged",
        new_account_id="acct_bbb",
        decided_by="user",
        actor="cli",
    )

    key = _pinned_key(db, tmp_path, "acct_bbb")
    assert key != "acct_aaa", (
        "adopted the merged-away account's canonical id as a native key"
    )
    assert key.startswith("export-"), key


def test_pinned_native_key_keeps_a_key_whose_twin_self_mapped_under_another_source(
    db: Database, tmp_path: Path
) -> None:
    """Residue is scoped to the source the candidate key belongs to.

    Both shapes that leave a self-map — a pre-fix pin, and the merge that
    re-points one onto the winner — write it under the SAME ``source_type`` /
    ``source_origin`` as the key they sit beside, because ``repoint`` re-accepts
    the ref on its original coordinates. So a self-map filed under a different
    source is some other account's history, and reading it as residue here drops
    this account's real key for a content key that rotates when the export grows
    — re-keying every row already imported and double-counting the overlap.
    """
    _pin_link(db, link_id="lnk_owner", account_id="acct_x", ref_value="acct_zzz")
    # acct_zzz's own pre-fix pin, left behind on a different source entirely.
    _pin_link(
        db,
        link_id="lnk_elsewhere",
        account_id="acct_zzz",
        ref_value="acct_zzz",
        source_type="ofx",
        source_origin="some-institution",
    )

    assert _pinned_key(db, tmp_path, "acct_x") == "acct_zzz"


def test_pinned_native_key_keeps_this_files_key_when_another_account_holds_it(
    db: Database, tmp_path: Path
) -> None:
    """Reuse must not answer the contradiction question before the gate asks it.

    ``_refuse_contradicted_bindings`` looks up whatever key the SourceAccount
    carries. Handing it the pin target's own remembered key makes the lookup
    resolve to the target and find nothing to contradict, so a file whose key
    already belongs to another account loads here instead — the same file's
    transactions on two accounts, with no per-account view able to show it.

    So reuse only fires while this file's own key is unclaimed. The PDF sibling
    is gated the identical way in ``_pdf_source_account``; a channel that skips
    the check is the fork this pair exists to prevent.
    """
    # With no links at all the helper returns the file's own natural key.
    bare = _pinned_key(db, tmp_path, "acct_never_seen")
    _pin_link(db, link_id="lnk_other", account_id="acct_other", ref_value=bare)
    _pin_link(db, link_id="lnk_x", account_id="acct_x", ref_value="statement-9f2c1234")

    assert _pinned_key(db, tmp_path, "acct_x") == bare, (
        "reused the pin target's key and hid this file's accepted owner"
    )


def _pinned_keys_for(db: Database, export: Path) -> list[str]:
    return [
        r[0]
        for r in db.execute(
            "SELECT DISTINCT source_account_key FROM raw.tabular_transactions "  # test input, not executing user SQL
            "WHERE source_file = ?",
            [str(export)],
        ).fetchall()
    ]


def test_two_accounts_named_for_one_file_get_their_own_keys(
    db: Database, tmp_path: Path
) -> None:
    """A new account's name seeds its key, so one file can hold two accounts."""
    from moneybin.services.import_service import ImportService

    create_core_tables(db)
    export = tmp_path / "joint.csv"
    export.write_text(
        "Date,Description,Amount,Balance\n2026-01-05,GROCERY,-52.30,3947.70\n"
    )
    for label in ("Checking", "Savings"):
        import_answering_gate(
            ImportService(db),
            export,
            ImportRequest(new_account=label, confirm=True, force=True),
            refresh=False,
        )

    keys = sorted(_pinned_keys_for(db, export))
    assert keys == ["checking", "savings"], keys


def test_a_label_with_no_ascii_alphanumerics_still_produces_its_own_key(
    db: Database, tmp_path: Path
) -> None:
    """``slugify`` keeps only ``[a-z0-9]``, so some real names slug to nothing.

    A name written in a non-Latin script — or in punctuation alone — leaves an
    empty slug, and an empty string is not a key: every such account lands on
    the same ``source_native`` coordinates, so the second one is refused as a
    contradicting binding and its statement never imports. The fallback is
    derived from the label rather than the file, so one name keeps one key
    across files and across pinned and unpinned imports.
    """
    from moneybin.services.import_service import ImportService

    create_core_tables(db)
    export = tmp_path / "joint.csv"
    export.write_text(
        "Date,Description,Amount,Balance\n2026-01-05,GROCERY,-52.30,3947.70\n"
    )
    for label in ("储蓄", "支票"):
        import_answering_gate(
            ImportService(db),
            export,
            ImportRequest(new_account=label, confirm=True, force=True),
            refresh=False,
        )

    keys = sorted(_pinned_keys_for(db, export))
    assert "" not in keys, f"an empty slug became the source key: {keys}"
    assert len(keys) == 2, f"the two labels collided onto one key: {keys}"


def test_a_third_pinned_reimport_of_a_growing_export_still_reuses_the_key(
    db: Database, tmp_path: Path
) -> None:
    """Reuse has to survive an arbitrary number of imports, not exactly two.

    Teaching the file's own content key alongside a borrowed one hands the
    account a second accepted key on the second import — and the third then
    sees two keys, no ``--new-account`` to choose between them, and refuses a
    file that was never ambiguous. The refusal exists for a genuinely forked
    account (a merge), not for one this import path forked itself.
    """
    from moneybin.services.import_service import ImportService

    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "  # test input, not executing user SQL
        "(account_id, account_type, institution_name, source_type) "
        "VALUES ('acct_pinned01', 'CHECKING', 'Bank', 'csv')"
    )
    link_dim_accounts(db)

    header = "Date,Description,Amount,Balance\n"
    rows = [
        "2026-01-05,GROCERY STORE PURCHASE,-52.30,3947.70\n",
        "2026-01-06,DIRECT DEPOSIT PAYROLL,2500.00,6447.70\n",
        "2026-01-07,COFFEE SHOP,-4.75,6442.95\n",
    ]
    export = tmp_path / "export.csv"
    keys_by_round: list[list[str]] = []
    for count in (1, 2, 3):
        export.write_text(header + "".join(rows[:count]))
        import_answering_gate(
            ImportService(db),
            export,
            ImportRequest(account="acct_pinned01", confirm=True, force=count > 1),
            refresh=False,
        )
        keys_by_round.append(sorted(_pinned_keys_for(db, export)))

    assert keys_by_round[2] == keys_by_round[0], (
        f"the export re-keyed across three imports: {keys_by_round}"
    )
    repeated = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_transactions "  # test input, not executing user SQL
        "WHERE source_file = ? AND amount = -52.30",
        [str(export)],
    ).fetchone()
    assert repeated is not None and repeated[0] == 1, (
        "the row present in all three exports was stored more than once"
    )
