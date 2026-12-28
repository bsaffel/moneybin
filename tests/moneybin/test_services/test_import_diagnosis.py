"""Every ``needs_help`` file carries a content-free diagnosis and ordered choices.

smart-import-recovery.md Requirements 12 to 16, on ``import files`` and the
rejected-layout path of ``import confirm``.
"""

from __future__ import annotations

import dataclasses
import json
from collections import Counter
from collections.abc import Callable, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, get_args

import duckdb
import openpyxl
import pytest
from pytest import LogCaptureFixture, MonkeyPatch
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.database import Database, DatabaseLockError, get_database
from moneybin.extractors.pdf import routing
from moneybin.extractors.pdf.ir import PdfDocument
from moneybin.extractors.pdf.metadata import StatementMetadata
from moneybin.extractors.pdf.recipe import UnplacedCause, UnplacedRow
from moneybin.mcp.tools.import_tools import import_files
from moneybin.metrics.registry import IMPORT_NEEDS_HELP_TOTAL
from moneybin.services.import_diagnosis import (
    BRIDGE_ELIGIBLE_REASONS,
    CAUSE_STAGES,
    ReasonCode,
    choices_for,
    diagnose,
)
from tests.moneybin.pdf_disclosure_helpers import use_mcp_host
from tests.moneybin.pdf_statement_fixtures import (
    CANARIES,
    CANARY_RECIPE,
    CANARY_ROWS,
    write_canary_statement_pdf,
    write_card_text_only_pdf,
    write_debit_credit_statement_pdf,
    write_european_statement_pdf,
    write_password_protected_pdf,
    write_scanned_statement_pdf,
)
from tests.moneybin.test_services.test_inbox_outcomes import (
    _balances_only_ofx,  # pyright: ignore[reportPrivateUsage]  # synthetic statement
)

_STAGES: dict[str, str | None] = {
    "low_confidence": "table",
    "no_transaction_table": "table",
    "transaction_table_underivable": "table",
    "reconciliation_failed": "balances",
    "replay_reconciliation_failed": "balances",
    "metadata_incomplete": "balances",
    "no_rows": "table",
    "unsupported_number_format": "amounts",
    "file_not_opened": "text",
    "file_unreadable": "text",
    "password_protected": "text",
    "date_format_mismatch": "dates",
    "rows_rejected": "table",
    "transform_failed": "table",
    "balances_only": "table",
    "load_failed": None,
    "import_refused": None,
    "unrecognized": None,
}
_NO_DOWNLOAD = {"file_not_opened", "load_failed", "import_refused"}


def test_every_reason_has_an_expected_stage() -> None:
    assert set(_STAGES) == set(get_args(ReasonCode))
    assert set(CAUSE_STAGES) == set(get_args(UnplacedCause))


def test_every_routing_reason_that_blocks_a_load_is_a_reason_code() -> None:
    routed = set(get_args(routing._Reason))  # pyright: ignore[reportPrivateUsage]  # the closed list under test

    assert routed - {"passed"} <= set(get_args(ReasonCode))


@pytest.mark.parametrize(("reason", "stage"), _STAGES.items())
def test_each_reason_names_its_stage_and_only_the_choices_that_apply(
    reason: str, stage: str | None
) -> None:
    diagnosis = diagnose(reason)

    assert (diagnosis.reason, diagnosis.stage) == (reason, stage)
    assert diagnosis.summary
    for file_type in ("pdf", "csv", "excel", "ofx"):
        kinds = [c.kind for c in choices_for(diagnosis, "a file", file_type)]
        expected = [] if reason in _NO_DOWNLOAD else ["download"]
        if reason == "password_protected":
            expected.insert(0, "unlock")
        if file_type == "pdf" and reason in BRIDGE_ELIGIBLE_REASONS:
            expected.append("ai_help")
        assert kinds == [*expected, "leave"]


def test_an_unknown_reason_fails_closed() -> None:
    diagnosis = diagnose("CANARY reason from the file")

    assert diagnosis.reason == "unrecognized"
    assert "CANARY" not in json.dumps(diagnosis.to_dict())
    assert "ai_help" not in [c.kind for c in choices_for(diagnosis, "a.pdf", "pdf")]


@pytest.mark.parametrize(
    ("causes", "stage"),
    [
        (["the date does not fit the statement period"], "dates"),
        (["the amount could not be read"], "amounts"),
        (["more columns than the layout has"], "table"),
        (
            [
                "the date does not fit the statement period",
                "the amount could not be read",
            ],
            "table",
        ),
    ],
)
def test_unplaced_rows_decide_the_stage(
    causes: list[UnplacedCause], stage: str
) -> None:
    rows = tuple(UnplacedRow(3, 12 + i, cause) for i, cause in enumerate(causes))

    diagnosis = diagnose("replay_reconciliation_failed", unplaced=rows, rows_read=57)

    assert diagnosis.stage == stage
    assert f"{len(rows)} of 57 rows could not be placed" in diagnosis.summary
    assert "page 3, line 12" in diagnosis.summary
    fields = diagnosis.to_dict()
    assert (fields["rows_read"], fields["rows_not_placed"]) == (57, len(rows))
    assert fields["rows"][0] == {"page": 3, "line": 12, "cause": causes[0]}


def test_a_csv_or_excel_row_is_never_called_a_line() -> None:
    """Its number counts data rows, not lines of the file."""
    row = UnplacedRow(None, 4, "the amount could not be read")

    diagnosis = diagnose("rows_rejected", unplaced=(row,), rows_read=9)

    assert "data row 4: the amount could not be read" in diagnosis.summary
    assert diagnosis.to_dict()["rows"] == [
        {"row": 4, "cause": "the amount could not be read"}
    ]


def test_a_file_with_accounts_only_does_not_claim_saved_balances() -> None:
    assert "balances" not in diagnose("balances_only", balances_found=False).saved
    assert "balances" in diagnose("balances_only", balances_found=True).saved


@pytest.mark.parametrize("reason", get_args(ReasonCode))
def test_an_attempt_that_saved_nothing_never_claims_it_did(reason: str) -> None:
    diagnosis = dataclasses.replace(diagnose(reason), nothing_saved=True)

    assert diagnosis.saved == "Nothing was imported."
    leave = choices_for(diagnosis, "a file", "csv")[-1]
    assert leave.step.text == "Leave it; nothing from this file is written"


# ── The command line ─────────────────────────────────────────────────────────

_TILLER = (
    "Date,Description,Category,Amount,Account,Account #,Institution,Transaction ID"
)
_CANARY_CELLS = (
    "31/45/2093",
    "CANARYFINCH TAILOR",
    "CANARYCAT",
    "-7319.53",
    "CANARYNAME Everyday",
    "886644220",
    "CANARYBANK",
    "canary-1",
)

Writer = Callable[[Path], Path]


def _text(name: str, content: str | bytes) -> Writer:
    def _write(folder: Path) -> Path:
        path = folder / name
        path.write_bytes(content if isinstance(content, bytes) else content.encode())
        return path

    return _write


def _missing(folder: Path) -> Path:
    return folder / "missing.csv"


def _workbook(name: str, *rows: Sequence[str]) -> Writer:
    def _write(folder: Path) -> Path:
        path = folder / name
        book = openpyxl.Workbook()
        sheet = book.active
        assert sheet is not None
        for row in rows:
            sheet.append(list(row))
        book.save(path)
        return path

    return _write


_BAD_DATE_CSV = _text("dates.csv", f"{_TILLER}\n{','.join(_CANARY_CELLS)}\n")
_BAD_DATE_XLSX = _workbook("dates.xlsx", _TILLER.split(","), _CANARY_CELLS)
# Dates load and amounts do not, so rows are rejected one by one. The account is
# plain: a new account's name is disclosed whether or not a row loads.
_BAD_AMOUNT_CELLS = (
    "04/17/2091",
    "CANARYFINCH TAILOR",
    "CANARYCAT",
    "-7319.53canary",
    "Everyday",
    "886644220",
    "CANARYBANK",
    "canary-1",
)
_BAD_ROW = ",".join(_BAD_AMOUNT_CELLS)
_BAD_AMOUNT_CSV = _text("amounts.csv", f"{_TILLER}\n{_BAD_ROW}\n")
_CORRUPT_OFX = _text(
    "corrupt.ofx", "OFXHEADER:100\n" + "\n".join(_CANARY_CELLS) + "\nnot ofx\n"
)

_GOOD_CELLS = ("01/05/2026", "Cafe", "Food", "-1.00", "Everyday", "1234", "Bank", "t1")
_GOOD_CSV = _text("good.csv", f"{_TILLER}\n{','.join(_GOOD_CELLS)}\n")

# write -> (reason, stage, file type, choices)
_CASES = [
    pytest.param(
        _CORRUPT_OFX, "file_unreadable", "text", "ofx", ["download"], id="corrupt-ofx"
    ),
    pytest.param(
        _text("balances.ofx", _balances_only_ofx()),
        "balances_only",
        "table",
        "ofx",
        ["download"],
        id="ofx-balances-only",
    ),
    pytest.param(
        _text("header.csv", "Date,Amount,Description\n"),
        "no_rows",
        "table",
        "csv",
        ["download"],
        id="header-only-csv",
    ),
    pytest.param(
        _text("empty.csv", ""), "no_rows", "table", "csv", ["download"], id="empty-csv"
    ),
    pytest.param(
        _BAD_DATE_CSV,
        "date_format_mismatch",
        "dates",
        "csv",
        ["download"],
        id="csv-dates",
    ),
    pytest.param(
        _BAD_DATE_XLSX,
        "date_format_mismatch",
        "dates",
        "excel",
        ["download"],
        id="xlsx-dates",
    ),
    pytest.param(
        _BAD_AMOUNT_CSV,
        "rows_rejected",
        "amounts",
        "csv",
        ["download"],
        id="csv-amounts",
    ),
    pytest.param(
        _text("corrupt.xlsx", b"not a workbook"),
        "file_unreadable",
        "text",
        "excel",
        ["download"],
        id="corrupt-xlsx",
    ),
    pytest.param(
        _text("corrupt.pdf", b"%PDF-1.4\nnot a pdf body\n"),
        "file_unreadable",
        "text",
        "pdf",
        ["download"],
        id="corrupt-pdf",
    ),
    pytest.param(
        write_password_protected_pdf,
        "password_protected",
        "text",
        "pdf",
        ["unlock", "download"],
        id="password-pdf",
    ),
    pytest.param(
        write_card_text_only_pdf,
        "no_transaction_table",
        "table",
        "pdf",
        ["download"],
        id="card-text-pdf",
    ),
    pytest.param(
        write_european_statement_pdf,
        "unsupported_number_format",
        "amounts",
        "pdf",
        ["download"],
        id="european-pdf",
    ),
    pytest.param(
        write_debit_credit_statement_pdf,
        "transaction_table_underivable",
        "table",
        "pdf",
        ["download", "ai_help"],
        id="debit-credit-pdf",
    ),
    pytest.param(
        _missing,
        "file_not_opened",
        "text",
        "csv",
        [],
        id="missing-csv",
    ),
]


@pytest.fixture
def profile(consent_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch) -> Path:
    """An isolated profile database and an empty folder for its files."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)
    folder = tmp_path / "statements"
    folder.mkdir()
    return folder


def _files(*paths: Path) -> tuple[int, list[dict[str, Any]]]:
    result = CliRunner().invoke(
        app, ["files", *map(str, paths), "--no-refresh", "-o", "json"]
    )
    return result.exit_code, json.loads(result.stdout)["data"]["files"]


@pytest.mark.integration
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize(("write", "reason", "stage", "file_type", "offers"), _CASES)
def test_import_files_explains_every_file_that_needs_help(
    profile: Path,
    write: Writer,
    reason: str,
    stage: str,
    file_type: str,
    offers: list[str],
    batch: bool,
) -> None:
    source = write(profile)
    others = [_text("notes.xyz", "not importable\n")(profile)] if batch else []
    count = IMPORT_NEEDS_HELP_TOTAL.labels(file_type=file_type, reason=reason)
    before = count._value.get()  # pyright: ignore[reportPrivateUsage]  # no public read

    exit_code, [row, *rest] = _files(source, *others)

    assert exit_code == 1
    assert row["outcome"] == "needs_help"
    assert (row["diagnosis"]["reason"], row["diagnosis"]["stage"]) == (reason, stage)
    assert [c["kind"] for c in row["choices"]] == [*offers, "leave"]
    assert count._value.get() == before + 1  # pyright: ignore[reportPrivateUsage]  # no public read
    # Only needs_help carries them.
    assert not any("diagnosis" in r or "choices" in r for r in rest)


@pytest.mark.integration
@pytest.mark.parametrize(
    "write",
    [
        pytest.param(
            _text(
                "preamble.csv",
                f"Example export\n\n{_TILLER}\n{_BAD_ROW}\n{_BAD_ROW}\n",
            ),
            id="csv",
        ),
        pytest.param(
            _workbook(
                "preamble.xlsx",
                ["Example export"],
                _TILLER.split(","),
                _BAD_AMOUNT_CELLS,
                _BAD_AMOUNT_CELLS,
            ),
            id="xlsx",
        ),
    ],
)
def test_a_rejected_row_below_a_preamble_is_named_by_its_data_row(
    profile: Path, write: Writer
) -> None:
    _, [row] = _files(write(profile))

    assert row["diagnosis"]["rows"] == [
        {"row": n, "cause": "the amount could not be read"} for n in (1, 2)
    ]
    assert "data row 2" in row["diagnosis"]["summary"]
    assert "line" not in row["diagnosis"]["summary"]


@pytest.mark.integration
def test_a_failed_transform_does_not_deny_the_accounts_it_saved(
    profile: Path, monkeypatch: MonkeyPatch
) -> None:
    def _fail(**_: Any) -> None:
        raise ValueError("CANARYFINCH")

    monkeypatch.setattr(
        "moneybin.extractors.tabular.transforms.transform_dataframe", _fail
    )
    source = _GOOD_CSV(profile)

    result = CliRunner().invoke(app, ["files", str(source), "--no-refresh"])

    with get_database(read_only=True) as db:
        links = db.execute("SELECT COUNT(*) FROM app.account_links").fetchone()
    assert links is not None
    assert links[0] > 0
    assert f"{source}: needs help" in result.stdout
    assert "No transactions were imported." in result.stdout
    assert "Nothing was imported" not in result.stdout
    assert "nothing from this file is written" not in result.stdout
    assert "CANARYFINCH" not in result.output


def _fail_routing(monkeypatch: MonkeyPatch, error: Exception) -> None:
    def _route(*_: Any) -> None:
        raise error

    monkeypatch.setattr(routing, "route_pdf_import", _route)


def _logged_outcomes() -> list[tuple[Any, ...]]:
    with get_database(read_only=True) as db:
        return db.execute("SELECT status, outcome FROM app.import_log").fetchall()


@pytest.mark.integration
@pytest.mark.parametrize(
    "error",
    [duckdb.CatalogException("no such table"), DatabaseLockError("locked")],
    ids=["duckdb", "moneybin"],
)
def test_a_database_error_while_routing_never_blames_the_pdf(
    profile: Path, monkeypatch: MonkeyPatch, error: Exception
) -> None:
    source = write_canary_statement_pdf(profile)
    _fail_routing(monkeypatch, error)

    single = CliRunner().invoke(
        app, ["files", str(source), "--no-refresh", "-o", "json"]
    )
    _, [row, _other] = _files(source, _text("notes.xyz", "no\n")(profile))

    # As any other command error, with no row that blames the file.
    assert single.exit_code != 0
    assert '"files"' not in single.output
    assert row["diagnosis"]["reason"] == "import_refused"
    assert [c["kind"] for c in row["choices"]] == ["leave"]
    assert _logged_outcomes() == []


@pytest.mark.integration
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize(
    "error",
    [AttributeError("no field 'CANARYFINCH'"), ValueError("bad value 'CANARYFINCH'")],
    ids=["bug", "value"],
)
def test_any_other_routing_error_is_logged_and_unrecognized(
    profile: Path,
    monkeypatch: MonkeyPatch,
    caplog: LogCaptureFixture,
    error: Exception,
    batch: bool,
) -> None:
    caplog.set_level("DEBUG", logger="moneybin")
    _fail_routing(monkeypatch, error)
    others = [_text("notes.xyz", "no\n")(profile)] if batch else []

    exit_code, [row, *_rest] = _files(write_canary_statement_pdf(profile), *others)

    assert exit_code == 1
    assert row["diagnosis"]["reason"] == "unrecognized"
    assert _logged_outcomes() == [("failed", "needs_help")]
    assert "CANARYFINCH" not in json.dumps(row)
    assert "CANARYFINCH" not in caplog.text


@pytest.mark.integration
@pytest.mark.parametrize(
    ("reason", "found"),
    [("metadata_incomplete", False), ("low_confidence", True)],
)
def test_balances_found_never_contradicts_the_reason(
    profile: Path, monkeypatch: MonkeyPatch, reason: str, found: bool
) -> None:
    """The layout's own anchors failed, though the default ones find balances."""
    real_route = routing.route_pdf_import

    def _route(doc: PdfDocument, db: Database) -> routing.RouteDecision:
        return dataclasses.replace(
            real_route(doc, db),
            reason=reason,  # type: ignore[arg-type]  # parametrized literal
            unplaced=(),
        )

    def _capture(*_: Any, **__: Any) -> StatementMetadata:
        return StatementMetadata(
            account_id=None,
            period_start=None,
            period_end=None,
            opening_balance=Decimal("1.00"),
            closing_balance=Decimal("2.00"),
        )

    monkeypatch.setattr(routing, "route_pdf_import", _route)
    monkeypatch.setattr("moneybin.extractors.pdf.metadata.capture_metadata", _capture)

    _, [row] = _files(write_debit_credit_statement_pdf(profile))

    assert row["diagnosis"]["balances_found"] is found


# ── A refresh that fails after the file was saved ────────────────────────────


def _needs_help_counts() -> Counter[str]:
    """The counter by reason, over every file type."""
    counts: Counter[str] = Counter()
    for metric in IMPORT_NEEDS_HELP_TOTAL.collect():
        for sample in metric.samples:
            if sample.name.endswith("_total"):
                counts[sample.labels["reason"]] += int(sample.value)
    return counts


def _new_counts(before: Counter[str]) -> dict[str, int]:
    return dict(_needs_help_counts() - before)


def _fail_refresh(*_: Any, **__: Any) -> None:
    raise RuntimeError("CANARY refresh")


@pytest.mark.integration
def test_a_failed_refresh_does_not_say_saving_the_balances_failed(
    profile: Path, monkeypatch: MonkeyPatch
) -> None:
    monkeypatch.setattr("moneybin.services.import_service._refresh", _fail_refresh)
    source = _text("balances.ofx", _balances_only_ofx())(profile)
    before = _needs_help_counts()

    result = CliRunner().invoke(app, ["files", str(source), "-o", "json"])

    [row] = json.loads(result.stdout)["data"]["files"]
    assert result.exit_code == 1
    assert row["diagnosis"]["reason"] == "balances_only"
    assert "CANARY" not in result.output
    assert _new_counts(before) == {"balances_only": 1}


@pytest.mark.integration
@pytest.mark.parametrize(
    ("write", "outcome", "counted"),
    [
        pytest.param(_GOOD_CSV, "imported", {}, id="imported"),
        pytest.param(
            _text("balances.ofx", _balances_only_ofx()),
            "needs_help",
            {"balances_only": 1},
            id="balances-only",
        ),
    ],
)
async def test_mcp_counts_a_file_once_by_what_became_of_it(
    profile: Path,
    monkeypatch: MonkeyPatch,
    write: Writer,
    outcome: str,
    counted: dict[str, int],
) -> None:
    monkeypatch.setattr("moneybin.orchestration.refresh.refresh", _fail_refresh)
    before = _needs_help_counts()

    response = await import_files(paths=[str(write(profile))])

    assert response.data.files[0].outcome == outcome
    assert _new_counts(before) == counted


@pytest.mark.integration
def test_an_ofx_institution_question_is_a_refusal_not_a_bad_file(profile: Path) -> None:
    import re

    text = re.sub(r"<FI>.*?</FI>", "", _balances_only_ofx(), flags=re.S)

    _, [row] = _files(_text("download.qfx", text)(profile))

    assert row["diagnosis"]["reason"] == "import_refused"
    assert [c["kind"] for c in row["choices"]] == ["leave"]


@pytest.mark.integration
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
def test_a_load_that_fails_partway_says_rows_may_be_saved(
    profile: Path, monkeypatch: MonkeyPatch, batch: bool
) -> None:
    def _fail(*_: Any, **__: Any) -> int:
        raise RuntimeError("CANARY disk full")

    monkeypatch.setattr(Database, "ingest_dataframe", _fail)
    source = _text(
        "good.csv",
        f"{_TILLER}\n01/05/2026,Cafe,Food,-1.00,Everyday,1234,Test Bank,t1\n",
    )(profile)
    others = [_text("notes.xyz", "not importable\n")(profile)] if batch else []

    exit_code, [row, *_rest] = _files(source, *others)

    assert exit_code == 1
    assert row["diagnosis"]["reason"] == "load_failed"
    assert "CANARY" not in json.dumps(row)


@pytest.mark.integration
@pytest.mark.parametrize(
    "reason",
    [r for r in get_args(routing._Reason) if r != "passed"],  # pyright: ignore[reportPrivateUsage]  # the closed list under test
)
def test_every_routing_reason_reaches_the_command_line(
    profile: Path, monkeypatch: MonkeyPatch, reason: str
) -> None:
    real_route = routing.route_pdf_import

    def _route(doc: PdfDocument, db: Database) -> routing.RouteDecision:
        return dataclasses.replace(
            real_route(doc, db),
            reason=reason,  # type: ignore[arg-type]  # parametrized literal
            unplaced=(),
            card_markers=("credit limit",),
        )

    monkeypatch.setattr(routing, "route_pdf_import", _route)

    _, [row] = _files(write_debit_credit_statement_pdf(profile))

    assert row["diagnosis"]["reason"] == reason
    assert row["diagnosis"]["stage"] == _STAGES[reason]
    assert ("ai_help" in [c["kind"] for c in row["choices"]]) == (
        reason in BRIDGE_ELIGIBLE_REASONS
    )


@pytest.mark.integration
def test_text_output_prints_the_reason_and_numbered_choices(profile: Path) -> None:
    source = write_debit_credit_statement_pdf(profile)

    result = CliRunner().invoke(app, ["files", str(source), "--no-refresh"])

    assert result.exit_code == 1
    lines = result.stdout.splitlines()
    start = lines.index(f"{source}: needs help")
    block = "\n".join(lines[start:])
    assert lines[start + 1].startswith("  Reason: ")
    assert lines[start + 2] == "  Nothing was imported."
    order = [block.index(f"\n  {n}. ") for n in (1, 2, 3)]
    assert order == sorted(order)
    assert f"\n       moneybin import preview {source}\n" in block
    # The numbered choices replace the prose hint that says the same thing.
    assert result.stdout.count("moneybin import preview") == 1


@pytest.mark.integration
def test_text_output_never_claims_saved_balances_were_not_written(
    profile: Path,
) -> None:
    source = _text("balances.ofx", _balances_only_ofx())(profile)

    result = CliRunner().invoke(app, ["files", str(source), "--no-refresh"])

    assert f"{source}: needs help" in result.stdout
    assert "Nothing was imported" not in result.stdout


@pytest.mark.integration
def test_an_unsupported_file_has_no_needs_help_block(profile: Path) -> None:
    source = write_scanned_statement_pdf(profile)

    result = CliRunner().invoke(app, ["files", str(source), "--no-refresh"])

    assert result.exit_code == 1
    assert ": needs help" not in result.stdout


@pytest.mark.integration
@pytest.mark.parametrize("output", ["text", "json"])
@pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
@pytest.mark.parametrize(
    ("write", "canaries"),
    [
        pytest.param(_BAD_DATE_CSV, _CANARY_CELLS, id="csv"),
        pytest.param(
            _BAD_AMOUNT_CSV,
            tuple(c for c in _BAD_AMOUNT_CELLS if c != "Everyday"),
            id="csv-amounts",
        ),
        pytest.param(_BAD_DATE_XLSX, _CANARY_CELLS, id="excel"),
        pytest.param(_CORRUPT_OFX, _CANARY_CELLS, id="ofx"),
        pytest.param(write_canary_statement_pdf, CANARIES, id="pdf"),
    ],
)
def test_no_text_from_a_failed_file_reaches_output_or_logs(
    profile: Path,
    caplog: LogCaptureFixture,
    write: Writer,
    canaries: tuple[str, ...],
    batch: bool,
    output: str,
) -> None:
    caplog.set_level("DEBUG", logger="moneybin")
    paths = [write(profile)]
    if batch:
        paths.append(_text("notes.xyz", "not importable\n")(profile))

    result = CliRunner().invoke(
        app, ["files", *map(str, paths), "--no-refresh", "-o", output]
    )

    assert result.exit_code == 1
    assert "needs_help" in result.stdout
    for canary in canaries:
        assert canary not in result.output
        assert canary not in caplog.text


@pytest.mark.integration
def test_a_read_error_quoting_the_file_is_not_repeated(
    profile: Path, monkeypatch: MonkeyPatch
) -> None:
    def _quote_a_cell(*_: Any, **__: Any) -> None:
        raise ValueError("invalid literal for int(): 'CANARYFINCH'")

    monkeypatch.setattr("moneybin.extractors.tabular.readers.read_file", _quote_a_cell)

    _, [row] = _files(_BAD_DATE_CSV(profile))

    assert row["diagnosis"]["reason"] == "file_unreadable"
    assert "CANARYFINCH" not in json.dumps(row)


@pytest.mark.integration
@pytest.mark.parametrize("output", ["text", "json"])
def test_a_rejected_ai_layout_is_explained_again(profile: Path, output: str) -> None:
    source = write_canary_statement_pdf(profile)
    # The balance anchors are last; without them nothing can be checked.
    anchors = CANARY_RECIPE["metadata_anchors"][:-2]
    recipe = {**CANARY_RECIPE, "metadata_anchors": anchors}
    response = profile / "response.json"
    response.write_text(json.dumps({"recipe": recipe, "rows": CANARY_ROWS}))

    result = CliRunner().invoke(
        app,
        [
            "confirm",
            str(source),
            "--confirm",
            "--bridge-response",
            str(response),
            "-o",
            output,
        ],
    )

    assert result.exit_code == 1, result.output
    if output == "json":
        data = json.loads(result.stdout)["data"]
        assert data["diagnosis"]["reason"] == "metadata_incomplete"
        assert data["diagnosis"]["stage"] == "balances"
        assert data["diagnosis"]["balances_found"] is False
        assert data["choices"][0]["kind"] == "download"
    else:
        assert f"{source}: needs help" in result.stdout
