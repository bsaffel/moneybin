"""Integration test: InboxService routes PDFs through the sync drain.

Confirms that a PDF dropped in the inbox folder is picked up by
InboxService.sync(), imported via ImportService._import_pdf(), and moved
to processed/YYYY-MM/ on success — without requiring any allowlist change
in the inbox layer (_classify accepts every regular file).
"""

from __future__ import annotations

import errno
import shutil
from dataclasses import replace
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import duckdb
import pytest
import yaml

import moneybin.extractors.pdf.bridge as bridge_mod
from moneybin.database import Database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.privacy.disclosure import host_for_recipient_name
from moneybin.services.consent_service import ConsentService
from moneybin.services.import_confirmation import (
    ImportConfirmationRequiredError,
    SignConventionProposal,
    confirmation_payload_dict,
)
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportResult, ImportService
from moneybin.services.inbox_service import (
    InboxService,
    InboxStop,
    InboxSyncResult,
)
from moneybin.tables import (
    ACCOUNT_LINKS,
    AUDIT_LOG,
    IMPORT_LOG,
    PDF_FORMATS,
    PDF_SEEDS,
    TABULAR_TRANSACTIONS,
    TableRef,
)
from tests.moneybin.db_helpers import (
    create_core_tables,
    link_dim_accounts,
    name_account,
)
from tests.moneybin.pdf_disclosure_helpers import (
    drain_cards_into_pending as _drain_cards,
)
from tests.moneybin.pdf_disclosure_helpers import (
    make_inbox_settings,
    name_card_institution,
    statement_account,
)
from tests.moneybin.pdf_statement_fixtures import (
    credits_first_card_bridge_response,
    write_credits_first_card_statement_pdf,
    write_debit_credit_statement_pdf,
    write_holdings_pdf,
)


@pytest.mark.integration
def test_inbox_processes_pdf(db: Database, tmp_path: Path) -> None:
    """A PDF that is not a statement seeds and moves to processed/."""
    year_month = "2026-05"
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()

    source = write_holdings_pdf(tmp_path)
    shutil.copy(source, svc.inbox_dir)

    result = svc.sync(year_month=year_month, refresh=False)

    # File must have left the inbox root.
    assert not (svc.inbox_dir / source.name).exists()

    # Exactly one file processed, none failed.
    assert len(result.processed) == 1
    assert len(result.failed) == 0

    entry = result.processed[0]
    assert entry["filename"] == source.name
    assert entry["file_type"] == "pdf"

    # File landed in processed/YYYY-MM/.
    processed_path = svc.root / "processed" / year_month / source.name
    assert processed_path.exists(), f"expected file at {processed_path}"

    # Verify the seed was written to raw.pdf_seeds.
    seed_row = db.execute("SELECT COUNT(*) FROM raw.pdf_seeds").fetchone()
    assert seed_row is not None
    assert seed_row[0] > 0, (
        "inbox import should have written at least one row to raw.pdf_seeds"
    )


@pytest.fixture()
def remembered_grant(db: Database) -> str:
    """A remembered ai_host consent, present while the inbox drains."""
    host = host_for_recipient_name("claude-code")
    assert host is not None
    grant, created = ConsentService(db).grant_host_consent(
        host=host, approved_via="cli_prompt", actor="test"
    )
    assert created
    return grant.grant_id


@pytest.fixture()
def bridge_forbidden(monkeypatch: pytest.MonkeyPatch) -> None:
    """Fail the test if anything builds a bridge request."""

    def _boom(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("inbox drain built a bridge request")

    monkeypatch.setattr(bridge_mod, "build_bridge_request", _boom)


def _count(db: Database, table: TableRef, where: str = "TRUE") -> int:
    row = db.execute(
        f"SELECT COUNT(*) FROM {table.full_name} WHERE {where}"  # noqa: S608  # test constants, not user input
    ).fetchone()
    assert row is not None
    return row[0]


@pytest.mark.usefixtures("bridge_forbidden", "remembered_grant")
def test_inbox_drain_never_builds_bridge_request(
    db: Database, tmp_path: Path, canary_pdf: Path
) -> None:
    """Unattended drain fails a bridge-eligible PDF even with a remembered grant."""
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    shutil.copy(canary_pdf, svc.inbox_dir / "canary_statement.pdf")

    result = svc.sync(year_month="2026-05", refresh=False)

    assert len(result.processed) == 0
    assert len(result.failed) == 1
    # The grant must not turn the refusal into a generic failure either.
    assert result.failed[0]["error_code"] == "needs_extraction"
    assert _count(db, AUDIT_LOG, "action = 'smart_import_parse'") == 0


@pytest.mark.usefixtures("bridge_forbidden")
def test_inbox_drain_fails_underivable_statement_with_needs_extraction(
    db: Database, tmp_path: Path
) -> None:
    """A statement the drain can't read lands in failed/, not in an opaque seed."""
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    shutil.copy(write_debit_credit_statement_pdf(tmp_path), svc.inbox_dir)

    result = svc.sync(year_month="2026-05", refresh=False)

    assert result.processed == []
    assert len(result.failed) == 1
    entry = result.failed[0]
    assert entry["error_code"] == "needs_extraction"
    assert entry["route_reason"] == "transaction_table_underivable"

    sidecar = yaml.safe_load((svc.root / str(entry["sidecar"])).read_text())
    assert sidecar["error_code"] == "needs_extraction"
    assert sidecar["route_reason"] == "transaction_table_underivable"
    assert "moneybin import preview" in sidecar["suggestion"]

    assert _count(db, PDF_SEEDS) == 0
    assert _count(db, IMPORT_LOG) == 1
    assert _count(db, IMPORT_LOG, "status = 'failed' AND rows_imported = 0") == 1


# ── Finishing the files that waited on a confirmed layout ────────────────────


@pytest.fixture
def refresh_runs(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Stand in for the refresh pipeline and count its runs."""
    run = MagicMock(return_value=RefreshResult(applied=True, duration_seconds=0.1))
    monkeypatch.setattr("moneybin.services.import_service._refresh", run)
    return run


def _confirm(
    db: Database,
    svc: InboxService,
    name: str,
    *,
    sign: str | None = None,
    save_format: bool = True,
    account: str | None = None,
) -> tuple[Path, ImportResult]:
    """Answer one pending file's sign question, as a surface does."""
    path = svc.pending_dir / "2026-05" / f"{name}.pdf"
    request = ImportRequest(
        confirm=sign is None,
        sign=sign,
        save_format=save_format,
        account_bindings={"@0": account} if account else None,
    )
    return path, ImportService(db).import_file(path, request, refresh=False)


def _pending_names(svc: InboxService) -> set[str]:
    return {p.stem for p in svc.pending_dir.rglob("*.pdf")}


def _sidecar(svc: InboxService, name: str) -> dict[str, object]:
    path = svc.pending_dir / "2026-05" / f"{name}.pdf.pending.yml"
    return yaml.safe_load(path.read_text())


def _account_proposals(svc: InboxService, name: str) -> list[dict[str, Any]]:
    return cast("list[dict[str, Any]]", _sidecar(svc, name)["account_proposals"])


@pytest.mark.integration
def test_confirming_one_layout_loads_every_file_waiting_on_it(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """35 statements, one answer: the other 34 load, are listed, and move."""
    cards = {f"card{i:02d}": (str(1000 + i), "01") for i in range(35)}
    svc = _drain_cards(db, tmp_path, cards)
    path, result = _confirm(db, svc, "card00")
    assert result.layout_key is not None
    assert result.layout_key == _sidecar(svc, "card01")["layout_key"]

    finished = svc.finish_confirmed_import(path, result)

    processed = svc.root / "processed" / "2026-05"
    assert finished.archived == processed / "card00.pdf"
    assert {(f.filename, f.status, f.row_count) for f in finished.files} == {
        (f"{name}.pdf", "imported", 6) for name in cards if name != "card00"
    }
    assert {f.moved_to for f in finished.files} == {
        f"processed/2026-05/{name}.pdf" for name in cards if name != "card00"
    }
    assert all(f.import_id and len(f.accounts_created) == 1 for f in finished.files)
    assert _pending_names(svc) == set()
    assert list(svc.pending_dir.rglob("*.yml")) == []
    assert _count(db, TABULAR_TRANSACTIONS) == 35 * 6
    refresh_runs.assert_called_once()
    assert result.core_tables_rebuilt


@pytest.mark.integration
def test_an_institution_moneybin_cannot_name_still_asks_about_each_statement(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """Two unnamed institutions can share a layout and an ending: no binding."""
    svc = _drain_cards(
        db,
        tmp_path,
        {
            "jan": ("1234", "01"),
            "mar": ("1234", "03"),
            "may": ("1234", "05"),
            "other-jan": ("5678", "01"),
            "other-mar": ("5678", "03"),
        },
    )
    path, result = _confirm(db, svc, "jan")

    finished = svc.finish_confirmed_import(path, result)

    by_name = {f.filename: f for f in finished.files}
    assert {name: f.status for name, f in by_name.items()} == {
        "mar.pdf": "confirmation_required",
        "may.pdf": "confirmation_required",
        "other-jan.pdf": "imported",
        "other-mar.pdf": "confirmation_required",
    }
    assert _pending_names(svc) == {"mar", "may", "other-mar"}
    for name in ("mar", "may", "other-mar"):
        entry = by_name[f"{name}.pdf"]
        assert entry.reason == "account_confirmation"
        assert entry.moved_to == f"pending/2026-05/{name}.pdf"
        assert entry.sidecar == f"pending/2026-05/{name}.pdf.pending.yml"
        sidecar = _sidecar(svc, name)
        assert sidecar["reason"] == "account_confirmation"
        assert sidecar["account_proposals"]
    assert db.execute(
        f"SELECT COUNT(DISTINCT account_id) FROM {ACCOUNT_LINKS.full_name}"  # noqa: S608  # TableRef constant
    ).fetchone() == (2,)
    refresh_runs.assert_called_once()


# ── Statements of one unseen account in one sync ─────────────────────────────


def _sync_statements(
    db: Database,
    tmp_path: Path,
    statements: dict[str, tuple[str, str]],
    extra_lines: dict[str, str] | None = None,
) -> tuple[InboxService, InboxSyncResult]:
    """Sync one card statement per ``name: (last four, month)``, no sign question."""
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    for name, (account_number, month) in statements.items():
        write_credits_first_card_statement_pdf(
            svc.inbox_dir,
            name=name,
            account_number=account_number,
            month=month,
            extra_line=(extra_lines or {}).get(name),
            card_disclosures=False,
        )
    return svc, svc.sync(year_month="2026-05", refresh=False)


@pytest.mark.integration
@pytest.mark.parametrize("recognized", [True, False])
def test_one_sync_creates_one_account_and_asks_about_the_rest(
    db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    recognized: bool,
) -> None:
    """The later statements see the account the first one created."""
    if recognized:
        name_card_institution(monkeypatch)

    _, result = _sync_statements(
        db,
        tmp_path,
        {"jan": ("1234", "01"), "mar": ("1234", "03"), "may": ("1234", "05")},
    )

    accounts = _account_ids(db)
    assert len(accounts) == 1
    assert len(result.processed) == 1
    assert [e["reason"] for e in result.pending] == ["account_confirmation"] * 2
    for entry in result.pending:
        proposals = cast("list[dict[str, Any]]", entry["account_proposals"])
        assert len(proposals) == 1
        assert {c["account_id"] for c in proposals[0]["candidates"]} == accounts


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_one_sync_keeps_different_last_fours_apart(
    db: Database, tmp_path: Path
) -> None:
    _, result = _sync_statements(
        db, tmp_path, {"a": ("1234", "01"), "b": ("5678", "03")}
    )

    assert len(_account_ids(db)) == 2
    assert len(result.processed) == 2
    assert result.pending == []


# ── One approval also covers the same card's other statements ────────────────


@pytest.fixture
def named_institution(monkeypatch: pytest.MonkeyPatch) -> None:
    """Let MoneyBin name the institution the synthetic card statement prints."""
    name_card_institution(monkeypatch)


def _account_ids(db: Database) -> set[str]:
    return {
        str(row[0])
        for row in db.execute(
            f"SELECT DISTINCT account_id FROM {ACCOUNT_LINKS.full_name}"  # noqa: S608  # TableRef constant
        ).fetchall()
    }


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_confirming_one_statement_loads_every_statement_of_that_card(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """35 statements printing one last four: one answer, one account."""
    months = ("01", "03", "05", "07", "08", "10", "12")
    periods = [f"{m}/{year}" for year in range(2020, 2025) for m in months]
    svc = _drain_cards(
        db, tmp_path, {f"s{i:02d}": ("1234", p) for i, p in enumerate(periods)}
    )
    path, result = _confirm(db, svc, "s00")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"] * 34
    assert not any(f.accounts_created for f in finished.files)
    assert _pending_names(svc) == set()
    assert _account_ids(db) == {result.accounts_created[0].account_id}
    assert _count(db, TABULAR_TRANSACTIONS) == 35 * 6
    refresh_runs.assert_called_once()


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_bound_statement_that_does_not_fit_still_fails(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The approval settles the account, never the checks on the rows."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01"), "bad": ("1234", "03")})
    write_credits_first_card_statement_pdf(
        svc.pending_dir / "2026-05", name="bad", month="03", unplaced_row=True
    )
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["failed"]
    assert _count(db, TABULAR_TRANSACTIONS) == 6


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_different_last_four_is_not_covered(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """Another card's first statement is its own account; its second one asks."""
    svc = _drain_cards(
        db,
        tmp_path,
        {
            "a": ("1234", "01"),
            "b": ("1234", "03"),
            "other-a": ("5678", "01"),
            "other-b": ("5678", "03"),
        },
    )
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status, f.reason) for f in finished.files] == [
        ("b.pdf", "imported", None),
        ("other-a.pdf", "imported", None),
        ("other-b.pdf", "confirmation_required", "account_confirmation"),
    ]
    assert _pending_names(svc) == {"other-b"}
    assert statement_account(db, "b.pdf") == statement_account(db, "a.pdf")
    assert statement_account(db, "other-a.pdf") != statement_account(db, "a.pdf")
    assert len(_account_ids(db)) == 2


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize(
    ("confirmed", "other"),
    [
        pytest.param("1234", None, id="waiting-file-prints-no-number"),
        pytest.param(None, None, id="neither-prints-a-number"),
        pytest.param("70001234", "90001234", id="longer-numbers-differ"),
        pytest.param("AB-991234", "CD-991234", id="letters-differ"),
        pytest.param("JNT-1234", "SAV-1234", id="letters-before-the-ending-differ"),
        pytest.param("1234", "SAV-1234", id="only-the-waiting-file-prints-letters"),
    ],
)
def test_a_statement_that_does_not_print_the_confirmed_card_stays_pending(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    confirmed: str | None,
    other: str | None,
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": (confirmed, "01"), "b": (other, "03")})
    path, result = _confirm(db, svc, "a", account="new" if confirmed is None else None)

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.reason) for f in finished.files] == [
        ("confirmation_required", "account_confirmation")
    ]
    assert _pending_names(svc) == {"b"}
    assert len(_account_ids(db)) == 1


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize(
    ("confirmed", "waiting"),
    [
        pytest.param("SAV-1234", "SAV-1234", id="same-letters"),
        pytest.param("SAV-1234", "1234", id="ending-only"),
        pytest.param("SAV-1234", "XXXX1234", id="masked-ending"),
        pytest.param("XXXX1234", "****1234", id="masks-differ"),
    ],
)
def test_a_statement_printing_the_same_identifier_or_its_ending_joins(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    confirmed: str,
    waiting: str,
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": (confirmed, "01"), "b": (waiting, "03")})
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"]
    assert statement_account(db, "b.pdf") == statement_account(db, "a.pdf")


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize(
    ("confirmed", "waiting", "binds"),
    [
        pytest.param("Harbor Joint", "Orchard Savings", False, id="differ"),
        pytest.param("Harbor Joint", "HARBOR  JOINT ...1234", True, id="same-name"),
        pytest.param("Harbor Joint", None, True, id="waiting-prints-none"),
        pytest.param(None, "Harbor Joint", False, id="confirmed-prints-none"),
    ],
)
def test_statements_printing_different_account_names_are_not_one_account(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    confirmed: str | None,
    waiting: str | None,
    binds: bool,
) -> None:
    printed = {"a": confirmed, "b": waiting}
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03")},
        extra_lines={
            name: f"Account Name: {label}" for name, label in printed.items() if label
        },
    )
    path, result = _confirm(db, svc, "a", account="new")

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.reason) for f in finished.files] == [
        ("imported", None)
        if binds
        else ("confirmation_required", "account_confirmation")
    ]
    assert len(_account_ids(db)) == 1


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize(
    ("printed", "binds"),
    [
        pytest.param("Savings", False, id="another-kind"),
        pytest.param("Credit Card", True, id="same-kind"),
    ],
)
def test_a_statement_printing_another_account_type_is_not_the_confirmed_card(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    printed: str,
    binds: bool,
) -> None:
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03")},
        extra_lines={"b": f"Account Type: {printed}"},
    )
    path, result = _confirm(db, svc, "a", account="new")

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.reason) for f in finished.files] == [
        ("imported", None)
        if binds
        else ("confirmation_required", "account_confirmation")
    ]
    assert len(_account_ids(db)) == 1


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_the_printed_account_name_stays_out_of_reprs_logs_and_payloads(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level("DEBUG")
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("SAV-1234", "01"), "b": ("SAV-1234", "03")},
        extra_lines={
            "a": "Account Name: Harbor Joint",
            "b": "Account Name: Orchard Savings",
        },
    )
    path, result = _confirm(db, svc, "a", account="new")
    assert result.confirmed_card is not None

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["confirmation_required"]
    shown = (
        repr(result.confirmed_card)
        # pdfminer's DEBUG records dump the page; logging/config.py silences them.
        + " ".join(
            record.getMessage()
            for record in caplog.records
            if record.name.startswith("moneybin")
        )
        + str([f.wire_fields() for f in finished.files])
    ).lower()
    for private in ("harbor", "orchard", "sav-1234", "sav1234"):
        assert private not in shown


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize("names", [("b", "c", "d"), ("d", "c", "b")])
@pytest.mark.parametrize(
    ("confirmed", "bound", "asked"),
    [
        pytest.param("1234", {"1234"}, {"70001234", "90001234"}, id="ending-only"),
        pytest.param(
            "70001234", {"1234", "70001234"}, {"90001234"}, id="longer-number"
        ),
    ],
)
def test_a_longer_number_the_confirmed_file_did_not_print_stays_pending(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    confirmed: str,
    bound: set[str],
    asked: set[str],
    names: tuple[str, ...],
) -> None:
    """Two longer numbers can share an ending, so neither may join on it alone."""
    numbers = dict(zip(names, ("1234", "70001234", "90001234"), strict=True))
    months = dict(zip(names, ("03", "05", "07"), strict=True))
    svc = _drain_cards(
        db,
        tmp_path,
        {
            "a": (confirmed, "01"),
            **{name: (number, months[name]) for name, number in numbers.items()},
        },
    )
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    outcome = {
        numbers[Path(f.filename).stem]: (f.status, f.reason) for f in finished.files
    }
    assert outcome == {
        **dict.fromkeys(bound, ("imported", None)),
        **dict.fromkeys(asked, ("confirmation_required", "account_confirmation")),
    }
    assert len(_account_ids(db)) == 1


@pytest.mark.integration
@pytest.mark.parametrize(
    ("line", "issuer"),
    [("Purchases: $225.00", "Chase"), ("Citizens of the valley", "Citi")],
)
def test_an_issuer_name_inside_another_word_names_no_institution(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, line: str, issuer: str
) -> None:
    """Two unknown institutions whose text only contains an issuer's letters."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03")},
        institutions={"b": "Larkspur Example Credit Union"},
        extra_lines={"a": line, "b": line},
    )
    assert not {"card_institution", "card_last_four"} & _sidecar(svc, "a").keys()
    path, result = _confirm(db, svc, "a")
    fingerprint = db.execute(
        "SELECT layout_fingerprint FROM app.pdf_formats"
    ).fetchone()
    assert fingerprint is not None
    # The saved layout still carries the detector's own answer.
    assert issuer in str(fingerprint[0])

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.reason) for f in finished.files] == [
        ("confirmation_required", "account_confirmation")
    ]


@pytest.mark.integration
def test_an_issuer_printed_as_a_word_still_covers_its_card(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03")},
        institutions={"a": "CHASE card services", "b": "CHASE card services"},
    )
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"]
    assert statement_account(db, "b.pdf") == statement_account(db, "a.pdf")


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize("last_four", [None, "5678"])
def test_a_statement_named_like_another_account_keeps_the_question(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, last_four: str | None
) -> None:
    """The gate stops at the shared ending, so the name is checked on its own."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03"), "c": ("1234", "05")},
        extra_lines={"b": "Account Name: Vacation Fund"},
    )
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "
        "(account_id, account_name, institution_slug, last_four) "
        "VALUES ('acct_vacation', 'Vacation Fund', 'fernhollow', ?)",
        [last_four],
    )
    link_dim_accounts(db)
    name_account(db, "acct_vacation", "Vacation Fund")
    path, result = _confirm(db, svc, "a", account="new")

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status, f.reason) for f in finished.files] == [
        ("b.pdf", "confirmation_required", "account_confirmation"),
        ("c.pdf", "imported", None),
    ]
    # The question itself is the ordinary gate's, unchanged.
    [proposal] = _account_proposals(svc, "b")
    assert [c["account_id"] for c in proposal["candidates"]] == [
        statement_account(db, "a.pdf")
    ]


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_statement_named_like_an_account_not_yet_refreshed_keeps_the_question(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """An account loaded moments ago is not in core, but its name is stored."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"old": ("5678", "01"), "a": ("1234", "03"), "b": ("1234", "05")},
        extra_lines={
            "old": "Account Name: Vacation Fund",
            "b": "Account Name: Vacation Fund",
        },
    )
    _confirm(db, svc, "old", account="new")
    path, result = _confirm(db, svc, "a", account="new")

    finished = svc.finish_confirmed_import(path, result)

    by_name = {f.filename: (f.status, f.reason) for f in finished.files}
    assert by_name["b.pdf"] == ("confirmation_required", "account_confirmation")


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_statement_named_like_the_confirmed_account_joins_it(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03")},
        extra_lines={"b": "Account Name: Vacation Fund"},
    )
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "
        "(account_id, account_name, institution_slug, last_four) "
        "VALUES ('acct_vacation', 'Vacation Fund', 'fernhollow', '1234')"
    )
    link_dim_accounts(db)
    name_account(db, "acct_vacation", "Vacation Fund")
    path, result = _confirm(db, svc, "a", account="acct_vacation")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"]
    assert statement_account(db, "b.pdf") == "acct_vacation"


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_importing_a_waiting_file_without_an_answer_binds_no_other(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The saved layout finishes the run, but nobody said whose account it is."""
    svc = _drain_cards(
        db, tmp_path, {"a": ("1234", "01"), "x": ("5678", "03"), "y": ("5678", "05")}
    )
    path, result = _confirm(db, svc, "a")
    svc.finish_confirmed_import(path, result, time_limit=0)
    unanswered = svc.pending_dir / "2026-05" / "x.pdf"
    loaded = ImportService(db).import_file(unanswered, refresh=False)
    assert loaded.outcome == "imported"
    assert loaded.confirmed_card is None

    finished = svc.finish_confirmed_import(unanswered, loaded)

    assert [(f.filename, f.status, f.reason) for f in finished.files] == [
        ("y.pdf", "confirmation_required", "account_confirmation")
    ]

    answered = svc.pending_dir / "2026-05" / "y.pdf"
    account = statement_account(db, "x.pdf")
    loaded = ImportService(db).import_file(
        answered, ImportRequest(account=account), refresh=False
    )
    assert loaded.confirmed_card is not None
    assert loaded.confirmed_card.account_id == account


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_accepting_a_statement_that_asked_nothing_binds_no_other(
    db: Database, tmp_path: Path
) -> None:
    """A bare ``--accept`` answers only a question the statement asked."""
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()
    path = write_credits_first_card_statement_pdf(
        svc.inbox_dir, name="a", card_disclosures=False
    )

    loaded = ImportService(db).import_file(
        path, ImportRequest(confirm=True), refresh=False
    )

    assert loaded.outcome == "imported"
    assert loaded.confirmed_card is None


# ── An account answer also covers the same card's other statements ───────────


def _answer_account(
    db: Database,
    svc: InboxService,
    entry: dict[str, object],
    account: str | None,
    *,
    save_format: bool = True,
) -> tuple[Path, ImportResult]:
    """Import one pending file with only an account answer, or with none."""
    path = svc.root / str(entry["moved_to"])
    request = ImportRequest(account=account, save_format=save_format)
    return path, ImportService(db).import_file(path, request, refresh=False)


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_layout_the_person_declined_is_not_saved_by_a_retry(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "
        "(account_id, account_name, institution_slug, last_four) "
        "VALUES ('acct_card', 'acct_card', 'fernhollow', '1234')"
    )
    link_dim_accounts(db)
    svc, synced = _sync_statements(
        db, tmp_path, {"jan": ("1234", "01"), "mar": ("1234", "03")}
    )
    assert len(synced.pending) == 2
    assert _count(db, PDF_FORMATS) == 0
    path, result = _answer_account(
        db, svc, synced.pending[0], "acct_card", save_format=False
    )

    finished = svc.finish_confirmed_import(path, result, save_format=False)

    assert [f.status for f in finished.files] == ["imported"]
    assert _count(db, PDF_FORMATS) == 0


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize("save_format", [True, False])
def test_a_retry_that_asks_again_keeps_the_choice_not_to_save(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, save_format: bool
) -> None:
    """Its printed commands must not save a layout the person declined."""
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {"jan": ("1234", "01"), "mar": ("1234", "03"), "may": ("1234", "05")},
        extra_lines={"may": "Account Name: Vacation Fund"},
    )
    (account,) = _account_ids(db)
    (entry,) = [e for e in synced.pending if e["filename"] == "mar.pdf"]
    path, result = _answer_account(db, svc, entry, account, save_format=save_format)

    finished = svc.finish_confirmed_import(path, result, save_format=save_format)

    assert [f.status for f in finished.files] == ["confirmation_required"]
    actions = cast("list[str]", _sidecar(svc, "may")["actions"])
    commands = [a for a in actions if "import confirm" in a]
    assert commands
    assert all(("--no-save-format" in a) is not save_format for a in commands)


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize("save_format", [True, False])
def test_one_account_answer_loads_the_other_statements_of_that_card(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, save_format: bool
) -> None:
    """Not saving the layout is a separate choice from naming the account."""
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {
            "jan": ("1234", "01"),
            "mar": ("1234", "03"),
            "may": ("1234", "05"),
            "jul": ("1234", "07"),
        },
    )
    (account,) = _account_ids(db)
    assert len(synced.pending) == 3
    path, result = _answer_account(
        db, svc, synced.pending[0], account, save_format=save_format
    )

    finished = svc.finish_confirmed_import(path, result, save_format=save_format)

    assert [f.status for f in finished.files] == ["imported"] * 2
    assert {f.bound_account.account_id for f in finished.files if f.bound_account} == {
        account
    }
    assert _pending_names(svc) == set()
    assert _account_ids(db) == {account}
    for name in ("jan", "mar", "may", "jul"):
        assert statement_account(db, f"{name}.pdf") == account
    refresh_runs.assert_called_once()


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_an_account_answer_leaves_another_last_four_waiting(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {
            "a1": ("1234", "01"),
            "a2": ("1234", "03"),
            "b1": ("5678", "05"),
            "b2": ("5678", "07"),
        },
    )
    (a2,) = (e for e in synced.pending if "a2" in str(e["moved_to"]))
    before = _sidecar(svc, "b2")
    assert before["reason"] == "account_confirmation"
    path, result = _answer_account(db, svc, a2, statement_account(db, "a1.pdf"))

    finished = svc.finish_confirmed_import(path, result)

    assert finished.files == []
    assert _pending_names(svc) == {"b2"}
    assert _sidecar(svc, "b2") == before


@pytest.mark.integration
def test_an_account_answer_for_an_unnamed_bank_binds_nothing_else(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {"jan": ("1234", "01"), "mar": ("1234", "03"), "may": ("1234", "05")},
    )
    (account,) = _account_ids(db)
    assert len(synced.pending) == 2
    path, result = _answer_account(db, svc, synced.pending[0], account)

    finished = svc.finish_confirmed_import(path, result)

    assert finished.files == []
    (left,) = _pending_names(svc)
    assert not {"card_institution", "card_last_four"} & _sidecar(svc, left).keys()


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_an_import_with_no_account_answer_retries_no_account_question(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {"jan": ("1234", "01"), "mar": ("1234", "03"), "may": ("1234", "05")},
    )
    # Loaded under the first answer, then imported again with none.
    (account,) = _account_ids(db)
    path, _ = _answer_account(db, svc, synced.pending[0], account)
    unanswered = ImportService(db).import_file(path, refresh=False)
    assert unanswered.confirmed_card is None

    finished = svc.finish_confirmed_import(path, unanswered)

    assert finished.files == []
    assert len(_pending_names(svc)) == 1


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_account_files_a_run_did_not_reach_stay_on_the_account_question(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc, synced = _sync_statements(
        db,
        tmp_path,
        {"jan": ("1234", "01"), "mar": ("1234", "03"), "may": ("1234", "05")},
    )
    (account,) = _account_ids(db)
    path, result = _answer_account(db, svc, synced.pending[0], account)

    finished = svc.finish_confirmed_import(path, result, time_limit=0)

    assert [(f.status, f.reason, f.needs_account) for f in finished.files] == [
        ("waiting", "time_limit", True)
    ]
    (left,) = _pending_names(svc)
    assert _sidecar(svc, left)["reason"] == "account_confirmation"


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_sign_and_account_questions_of_one_card_are_each_tried_once(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """One answer covers both lists; another layout's sign question stays out."""
    svc = _drain_cards(
        db,
        tmp_path,
        {
            "a": ("1234", "01"),
            "b": ("1234", "03"),
            "c": ("1234", "07"),
            "elsewhere": ("1234", "05"),
        },
    )
    other = svc.pending_dir / "2026-05" / "elsewhere.pdf.pending.yml"
    other.write_text(
        yaml.safe_dump({**_sidecar(svc, "elsewhere"), "layout_key": "0" * 16})
    )
    waiting = svc.pending_dir / "2026-05" / "b.pdf.pending.yml"
    path, result = _confirm(db, svc, "a")
    # The layout is saved now, so b's own question becomes the account one.
    with pytest.raises(ImportConfirmationRequiredError) as asked:
        ImportService(db).import_file(
            waiting.with_name("b.pdf"),
            ImportRequest(),
            refresh=False,
            unattended=True,
            include_unmaterialized_account_candidates=True,
        )
    InboxService.write_pending_sidecar(
        InboxStop(waiting.with_name("b.pdf"), asked.value.outcome, ImportRequest())
    )
    assert _sidecar(svc, "b")["reason"] == "account_confirmation"
    assert _sidecar(svc, "c")["reason"] == "sign_convention"

    finished = svc.finish_confirmed_import(path, result)

    assert sorted((f.filename, f.status) for f in finished.files) == [
        ("b.pdf", "imported"),
        ("c.pdf", "imported"),
    ]
    assert _pending_names(svc) == {"elsewhere"}


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_the_account_questions_card_stays_out_of_every_payload(
    db: Database, tmp_path: Path
) -> None:
    svc, synced = _sync_statements(
        db, tmp_path, {"jan": ("1234", "01"), "mar": ("1234", "03")}
    )
    path = svc.root / str(synced.pending[0]["moved_to"])
    with pytest.raises(ImportConfirmationRequiredError) as asked:
        ImportService(db).import_file(
            path,
            refresh=False,
            unattended=True,
            include_unmaterialized_account_candidates=True,
        )
    assert asked.value.outcome.card == ("fernhollow", "1234")

    payload = confirmation_payload_dict(asked.value.outcome)

    assert "card" not in payload
    assert "card=" not in repr(asked.value.outcome)
    assert not any("card" in key for key in synced.pending[0])


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_an_ai_recipe_nobody_approved_covers_no_other_file(
    db: Database, tmp_path: Path
) -> None:
    """The recipe is the AI's; only the request can carry a person's answer."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01")})
    response = credits_first_card_bridge_response()
    response["recipe"]["sign_convention"] = "negative_is_expense"

    applied = ImportService(db).apply_pdf_bridge_response(
        svc.pending_dir / "2026-05" / "a.pdf", response, ImportRequest()
    )

    assert applied.import_result is not None
    assert applied.import_result.confirmed_card is None


@pytest.mark.parametrize(
    ("request_", "answered"),
    [
        (ImportRequest(), False),
        (ImportRequest(account_bindings={}), False),
        (ImportRequest(account_label="Vacation Fund", force=True), False),
        (ImportRequest(confirm=True), True),
        (ImportRequest(sign="negative_is_income"), True),
        (ImportRequest(account_bindings={"@0": "new"}), True),
        (ImportRequest(account="Vacation Fund"), True),
        (ImportRequest(new_account="Vacation Fund"), True),
    ],
)
def test_which_requests_carry_a_persons_answer(
    request_: ImportRequest, answered: bool
) -> None:
    assert request_.carries_answer is answered


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_file_bound_under_the_approval_names_its_account(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """Only a file the approval bound says so; a new account is listed as created."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1234", "01"), "b": ("1234", "03"), "other": ("5678", "01")},
    )
    path, result = _confirm(db, svc, "a")
    [account] = result.accounts_created

    finished = svc.finish_confirmed_import(path, result)

    rows = {f.filename: f.wire_fields() for f in finished.files}
    assert rows["b.pdf"]["bound_account"] == {
        "account_id": account.account_id,
        "account_name": account.account_name,
    }
    assert "bound_account" not in rows["other.pdf"]
    assert "accounts_created" not in rows["b.pdf"]


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_two_accounts_with_the_confirmed_ending_keep_the_question(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(
        db, tmp_path, {"a": ("1234", "01"), "b": ("1234", "03"), "c": ("1234", "05")}
    )
    _confirm(db, svc, "c", account="new")
    path, result = _confirm(db, svc, "a", account="new")
    assert len(_account_ids(db)) == 2

    finished = svc.finish_confirmed_import(path, result)

    by_name = {f.filename: (f.status, f.reason) for f in finished.files}
    assert by_name["b.pdf"] == ("confirmation_required", "account_confirmation")
    assert "b" in _pending_names(svc)
    assert len(_account_ids(db)) == 2


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_card_confirmed_into_an_existing_account_takes_its_statements_there(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The person's account choice for one statement holds for the others."""
    svc = _drain_cards(
        db, tmp_path, {"old": ("5678", "01"), "a": ("1234", "03"), "b": ("1234", "05")}
    )
    _, old = _confirm(db, svc, "old")
    account_id = old.accounts_created[0].account_id
    path, result = _confirm(db, svc, "a", account=account_id)

    svc.finish_confirmed_import(path, result)

    assert statement_account(db, "b.pdf") == account_id
    assert _account_ids(db) == {account_id}


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
@pytest.mark.parametrize("matching", [1, 2])
def test_accounts_already_in_core_are_weighed_too(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, matching: int
) -> None:
    """One refreshed account with this ending is the card; a second is a doubt."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01"), "b": ("1234", "03")})
    create_core_tables(db)
    accounts = [f"acct_card_{i}" for i in range(matching)]
    for account_id in accounts:
        db.execute(
            "INSERT INTO core.dim_accounts "
            "(account_id, account_name, institution_slug, last_four) "
            "VALUES (?, ?, 'fernhollow', '1234')",
            [account_id, account_id],
        )
    link_dim_accounts(db)
    path, result = _confirm(db, svc, "a", account=accounts[0])

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == [
        "imported" if matching == 1 else "confirmation_required"
    ]
    assert _account_ids(db) == set(accounts)
    if matching == 1:
        assert statement_account(db, "b.pdf") == accounts[0]


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_confirmed_bridge_recipe_covers_the_same_card(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """A layout read from an AI recipe carries its card like any other."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01"), "b": ("1234", "03")})
    path = svc.pending_dir / "2026-05" / "a.pdf"
    applied = ImportService(db).apply_pdf_bridge_response(
        path, credits_first_card_bridge_response(), ImportRequest(confirm=True)
    )
    assert applied.import_result is not None

    finished = svc.finish_confirmed_import(path, applied.import_result)

    assert [f.status for f in finished.files] == ["imported"]
    assert len(_account_ids(db)) == 1


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_confirmed_card_never_moves_a_statement_already_on_an_account(
    db: Database, tmp_path: Path
) -> None:
    """The file's own accepted link wins, and is not refused as a contradiction."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01"), "b": ("1234", "03")})
    _, first = _confirm(db, svc, "b", account="new")
    path, second = _confirm(db, svc, "a", account="new")
    assert second.confirmed_card is not None

    again = ImportService(db).import_file(
        path.with_name("b.pdf"),
        ImportRequest(force=True),
        refresh=False,
        confirmed_card=second.confirmed_card,
    )

    assert again.outcome is not None
    assert statement_account(db, "b.pdf") == first.accounts_created[0].account_id


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_a_confirmed_card_from_another_institution_binds_nothing(
    db: Database, tmp_path: Path
) -> None:
    """Institutions never share a layout_key, so only the gate can show this."""
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01"), "b": ("1234", "03")})
    path, result = _confirm(db, svc, "a")
    confirmed = result.confirmed_card
    assert confirmed is not None
    elsewhere = replace(confirmed, card=replace(confirmed.card, institution="larkspur"))

    with pytest.raises(ImportConfirmationRequiredError) as asked:
        ImportService(db).import_file(
            path.with_name("b.pdf"),
            refresh=False,
            include_unmaterialized_account_candidates=True,
            confirmed_card=elsewhere,
        )

    assert asked.value.outcome.reason == "account_confirmation"


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_the_waiting_statements_of_one_card_can_be_counted_before_the_answer(
    db: Database, tmp_path: Path
) -> None:
    """The sidecars name the card, so the count needs no database and no PDF."""
    svc = _drain_cards(
        db,
        tmp_path,
        {
            "a": ("1234", "01"),
            "b": ("1234", "03"),
            "old": ("1234", "05"),
            "other": ("5678", "01"),
            "none": (None, "01"),
        },
    )
    sidecar = _sidecar(svc, "a")
    assert (sidecar["card_institution"], sidecar["card_last_four"]) == (
        "fernhollow",
        "1234",
    )
    assert not {"card_institution", "card_last_four"} & _sidecar(svc, "none").keys()
    old = {k: v for k, v in _sidecar(svc, "old").items() if not k.startswith("card_")}
    pending = svc.pending_dir / "2026-05"
    (pending / "old.pdf.pending.yml").write_text(yaml.safe_dump(old))
    reader = InboxService(db=None, settings=make_inbox_settings(tmp_path))
    key = reader.pending_layout_key(pending / "a.pdf")
    assert key is not None

    assert reader.count_waiting_same_card(key, pending / "a.pdf") == 1
    assert reader.count_waiting_same_card(key, pending / "other.pdf") == 0
    assert reader.count_waiting_same_card(key, pending / "none.pdf") == 0
    assert reader.count_waiting_same_card(key, pending / "old.pdf") == 0
    # A file with no sidecar brings the card its own question named.
    outside = tmp_path / "outside.pdf"
    assert reader.count_waiting_same_card(key, outside) == 0
    assert (
        reader.count_waiting_same_card(key, outside, card=("fernhollow", "1234")) == 2
    )


@pytest.mark.integration
def test_an_institution_moneybin_cannot_name_puts_no_card_in_the_sidecar(
    db: Database, tmp_path: Path
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01")})

    assert not {"card_institution", "card_last_four"} & _sidecar(svc, "a").keys()


@pytest.mark.integration
@pytest.mark.usefixtures("named_institution")
def test_the_card_stays_out_of_every_payload(db: Database, tmp_path: Path) -> None:
    svc = _drain_cards(db, tmp_path, {"a": ("1234", "01")})
    with pytest.raises(ImportConfirmationRequiredError) as asked:
        ImportService(db).import_file(
            svc.pending_dir / "2026-05" / "a.pdf", refresh=False
        )
    proposed = asked.value.outcome.proposed
    assert isinstance(proposed, SignConventionProposal)
    assert proposed.card == ("fernhollow", "1234")

    payload = confirmation_payload_dict(asked.value.outcome)

    assert not any("card" in key for key in payload)
    assert "1234" not in str(payload)


@pytest.mark.integration
def test_files_that_did_not_wait_on_this_question_are_left_alone(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """A sidecar with no key, another layout, or another question is untouched."""
    svc = _drain_cards(
        db,
        tmp_path,
        {
            name: (str(1000 + i), "01")
            for i, name in enumerate(("answered", "old", "elsewhere", "broken"))
        },
    )
    edits: dict[str, dict[str, object]] = {
        "old": {"layout_key": None},
        "elsewhere": {"layout_key": "0" * 16},
    }
    before: dict[str, str] = {}
    for name in ("old", "elsewhere", "broken"):
        sidecar = svc.pending_dir / "2026-05" / f"{name}.pdf.pending.yml"
        text = (
            yaml.safe_dump({**_sidecar(svc, name), **edits[name]})
            if name in edits
            else "actions: [unclosed\n"
        )
        sidecar.write_text(text)
        before[name] = text
    path, result = _confirm(db, svc, "answered")

    finished = svc.finish_confirmed_import(path, result)

    assert finished.files == []
    assert finished.archived is not None
    for name, text in before.items():
        sidecar = svc.pending_dir / "2026-05" / f"{name}.pdf.pending.yml"
        assert sidecar.read_text() == text
    assert _pending_names(svc) == {"old", "elsewhere", "broken"}
    refresh_runs.assert_called_once()


@pytest.mark.integration
@pytest.mark.parametrize("told", [True, False])
def test_a_layout_that_was_not_saved_retries_nothing(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, told: bool
) -> None:
    """Whether or not the caller passes save_format, the saved layout decides."""
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    path, result = _confirm(db, svc, "a", save_format=False)

    finished = svc.finish_confirmed_import(path, result, save_format=not told)

    assert finished.archived is not None
    assert finished.files == []
    assert _sidecar(svc, "b")["reason"] == "sign_convention"
    refresh_runs.assert_called_once()


@pytest.mark.integration
@pytest.mark.parametrize("stop", ["inbox_busy", "time_limit"])
def test_a_run_that_stops_lists_the_files_waiting_and_a_rerun_finishes(
    db: Database, tmp_path: Path, refresh_runs: MagicMock, stop: str
) -> None:
    """The confirmed file stays loaded, and any waiting file finishes the rest."""
    cards = {name: (str(1000 + i), "01") for i, name in enumerate("abcd")}
    svc = _drain_cards(db, tmp_path, cards)
    path, result = _confirm(db, svc, "a")

    if stop == "inbox_busy":
        other = InboxService(db=None, settings=make_inbox_settings(tmp_path))
        with other.acquire_lock():
            finished = svc.finish_confirmed_import(path, result)
    else:
        finished = svc.finish_confirmed_import(path, result, time_limit=0)

    assert finished.archived is not None
    assert [(f.filename, f.status, f.reason) for f in finished.files] == [
        (f"{name}.pdf", "waiting", stop) for name in "bcd"
    ]
    assert finished.files[0].moved_to == "pending/2026-05/b.pdf"
    refresh_runs.assert_called_once()

    path, result = _confirm(db, svc, "c")
    rerun = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status) for f in rerun.files] == [
        ("b.pdf", "imported"),
        ("d.pdf", "imported"),
    ]
    assert _pending_names(svc) == set()


@pytest.mark.integration
def test_the_time_limit_is_checked_between_files(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Files loaded before the limit stay loaded; the rest are recounted."""
    cards = {name: (str(1000 + i), "01") for i, name in enumerate("abcd")}
    svc = _drain_cards(db, tmp_path, cards)
    path, result = _confirm(db, svc, "a")
    # The start, then one reading before each file.
    clock = MagicMock(monotonic=MagicMock(side_effect=[0.0, 1.0, 6.0]))
    monkeypatch.setattr("moneybin.services.inbox_service.time", clock)

    finished = svc.finish_confirmed_import(path, result, time_limit=5)

    assert [(f.filename, f.status) for f in finished.files] == [
        ("b.pdf", "imported"),
        ("c.pdf", "waiting"),
        ("d.pdf", "waiting"),
    ]
    assert _sidecar(svc, "c")["files_waiting"] == 2
    assert _pending_names(svc) == {"c", "d"}


@pytest.mark.integration
def test_the_other_answer_reaches_the_waiting_files_too(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """``--sign`` answers the same question, so its direction carries over."""
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    path, result = _confirm(db, svc, "a", sign="negative_is_expense")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"]
    # The one waiting file replayed a person's override, which is never silent.
    assert finished.files[0].sign_override_replayed
    # Each statement prints one 150.00 charge, now recorded as printed.
    assert _count(db, TABULAR_TRANSACTIONS, "amount = 150.00") == 2


@pytest.mark.integration
def test_a_question_asked_again_is_recounted(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A file still asking this question keeps its key and states the new count."""
    cards = {name: (str(1000 + i), "01") for i, name in enumerate("abc")}
    svc = _drain_cards(db, tmp_path, cards)
    assert _sidecar(svc, "b")["files_waiting"] == 3
    with pytest.raises(ImportConfirmationRequiredError) as asked:
        ImportService(db).import_file(
            svc.pending_dir / "2026-05" / "b.pdf", refresh=False
        )
    path, result = _confirm(db, svc, "a")
    monkeypatch.setattr(
        ImportService, "import_file", MagicMock(side_effect=asked.value)
    )

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.reason, f.moved_to) for f in finished.files] == [
        ("confirmation_required", "sign_convention", f"pending/2026-05/{name}.pdf")
        for name in "bc"
    ]
    for name in "bc":
        assert _sidecar(svc, name)["files_waiting"] == 2
        assert _sidecar(svc, name)["layout_key"] == result.layout_key


@pytest.mark.integration
def test_a_file_already_imported_still_finishes_the_rest(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """A crash after the commit leaves the file pending; confirming again resumes."""
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    _confirm(db, svc, "a")
    path, result = _confirm(db, svc, "a")
    assert result.already_imported
    assert result.layout_key is None

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status) for f in finished.files] == [("b.pdf", "imported")]
    assert _pending_names(svc) == set()


@pytest.mark.integration
def test_a_waiting_copy_of_an_imported_file_is_archived(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "copy": ("1000", "01")})
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.status, f.moved_to) for f in finished.files] == [
        ("already_imported", "processed/2026-05/copy.pdf")
    ]


@pytest.mark.integration
@pytest.mark.usefixtures("bridge_forbidden", "remembered_grant")
def test_a_retry_that_fails_moves_to_failed_with_its_reason(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """One bad file does not stop the others, and never starts an AI step."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1000", "01"), "bad": ("1001", "01"), "good": ("1002", "01")},
    )
    unreadable = write_debit_credit_statement_pdf(tmp_path)
    shutil.copy(unreadable, svc.pending_dir / "2026-05" / "bad.pdf")
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    bad, good = finished.files
    assert (bad.filename, bad.status, bad.error_code) == (
        "bad.pdf",
        "failed",
        "needs_extraction",
    )
    assert bad.moved_to == "failed/2026-05/bad.pdf"
    assert bad.sidecar == "failed/2026-05/bad.pdf.error.yml"
    sidecar = yaml.safe_load((svc.root / bad.sidecar).read_text())
    assert sidecar["error_code"] == "needs_extraction"
    assert good.status == "imported"
    assert list(svc.pending_dir.rglob("*.*")) == []
    # No staging marker, which a later drain would put back in the inbox.
    assert svc.recover_staging() == []


@pytest.mark.integration
@pytest.mark.usefixtures("bridge_forbidden", "remembered_grant")
def test_a_retry_with_a_row_it_cannot_place_fails_alone(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The saved layout reads the file, but one row does not fit: nothing loads."""
    svc = _drain_cards(
        db,
        tmp_path,
        {"a": ("1000", "01"), "bad": ("1001", "01"), "good": ("1002", "01")},
    )
    write_credits_first_card_statement_pdf(
        svc.pending_dir / "2026-05",
        name="bad",
        account_number="1001",
        unplaced_row=True,
    )
    path, result = _confirm(db, svc, "a")

    finished = svc.finish_confirmed_import(path, result)

    bad, good = finished.files
    assert (bad.filename, bad.status, bad.outcome, bad.row_count) == (
        "bad.pdf",
        "failed",
        "needs_help",
        0,
    )
    assert bad.moved_to == "failed/2026-05/bad.pdf"
    assert bad.sidecar is not None
    sidecar = yaml.safe_load((svc.root / bad.sidecar).read_text())
    for said in (str(bad.message), sidecar["message"]):
        assert "1 of 7 rows could not be placed" in said
        assert "more columns than the layout has" in said
        assert "ANNUAL FEE" not in said
        assert "73.19" not in said
    assert good.status == "imported"
    assert finished.still_waiting == 0
    assert _count(db, TABULAR_TRANSACTIONS) == 2 * 6
    assert _pending_names(svc) == set()


_THE_FILE = "the file being retried"


def _name_the_file(error: Exception, path: Path) -> None:
    """Point an OSError written with ``_THE_FILE`` at the test's real path."""
    if isinstance(error, OSError) and error.filename == _THE_FILE:
        error.filename = str(path)


@pytest.mark.integration
@pytest.mark.parametrize(
    "error",
    [
        duckdb.InterruptException("interrupted"),
        duckdb.ConnectionException("closed"),
        duckdb.FatalException("database has been invalidated"),
        duckdb.InternalException("internal"),
        duckdb.IOException("could not write"),
        duckdb.OutOfMemoryException("out of memory"),
        duckdb.TransactionException("transaction is aborted"),
        duckdb.CatalogException("table does not exist"),
        duckdb.BinderException("column does not exist"),
        MemoryError(),
        OSError(errno.ENOSPC, "No space left on device"),
        OSError(errno.EMFILE, "Too many open files", _THE_FILE),
        FileNotFoundError(errno.ENOENT, "No such file", "/lib/other"),
    ],
    ids=repr,
)
def test_an_error_that_is_not_the_files_leaves_the_files_pending(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
) -> None:
    """The run stops, nothing goes to failed/, and a later import finishes it."""
    svc = _drain_cards(
        db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01"), "c": ("1002", "01")}
    )
    path, result = _confirm(db, svc, "a")
    _name_the_file(error, svc.pending_dir / "2026-05" / "b.pdf")
    with monkeypatch.context() as patched:
        patched.setattr(ImportService, "import_file", MagicMock(side_effect=error))
        finished = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status, f.reason) for f in finished.files] == [
        ("b.pdf", "waiting", "error"),
        ("c.pdf", "waiting", "error"),
    ]
    assert _pending_names(svc) == {"b", "c"}

    path, result = _confirm(db, svc, "c")
    rerun = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status) for f in rerun.files] == [("b.pdf", "imported")]


@pytest.mark.integration
@pytest.mark.parametrize(
    ("error", "error_code"),
    [
        (ValueError("bad row"), "value_error"),
        (duckdb.ConversionException("bad date"), "import_error"),
        (FileNotFoundError("File not found"), "file_not_found"),
        (OSError("cannot decode image"), "import_error"),
        (
            PermissionError(errno.EACCES, "Permission denied", _THE_FILE),
            "permission_error",
        ),
    ],
    ids=repr,
)
def test_an_error_about_one_file_does_not_stop_the_others(
    db: Database,
    tmp_path: Path,
    refresh_runs: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    error_code: str,
) -> None:
    svc = _drain_cards(
        db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01"), "c": ("1002", "01")}
    )
    path, result = _confirm(db, svc, "a")
    bad = svc.pending_dir / "2026-05" / "b.pdf"
    _name_the_file(error, bad)
    real_import = ImportService.import_file

    def import_file(
        self: ImportService, src: Path, *args: Any, **kwargs: Any
    ) -> ImportResult:
        if src == bad:
            raise error
        return real_import(self, src, *args, **kwargs)

    monkeypatch.setattr(ImportService, "import_file", import_file)

    finished = svc.finish_confirmed_import(path, result)

    assert [(f.filename, f.status, f.error_code) for f in finished.files] == [
        ("b.pdf", "failed", error_code),
        ("c.pdf", "imported", None),
    ]
    assert finished.files[0].sidecar == "failed/2026-05/b.pdf.error.yml"
    assert (svc.root / finished.files[0].sidecar).exists()
    assert _pending_names(svc) == set()


@pytest.mark.integration
def test_a_symlink_in_pending_is_never_retried(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The drain refuses symlinks, so a waiting one is neither counted nor loaded."""
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    link = svc.pending_dir / "2026-05" / "b.pdf"
    target = tmp_path / "elsewhere.pdf"
    link.rename(target)
    link.symlink_to(target)
    path, result = _confirm(db, svc, "a")
    assert result.layout_key is not None

    assert svc.waiting_files(result.layout_key, exclude=path) == []
    assert svc.finish_confirmed_import(path, result).files == []
    assert link.is_symlink()


@pytest.mark.integration
def test_a_failed_refresh_is_recorded_and_never_raised(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    path, result = _confirm(db, svc, "a")
    refresh_runs.side_effect = RuntimeError("the pipeline died")

    finished = svc.finish_confirmed_import(path, result)

    assert [f.status for f in finished.files] == ["imported"]
    assert result.transforms_error
    assert not result.core_tables_rebuilt


@pytest.mark.integration
def test_refresh_false_leaves_the_refresh_to_the_caller(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    path, result = _confirm(db, svc, "a")

    svc.finish_confirmed_import(path, result, refresh=False)

    refresh_runs.assert_not_called()


@pytest.mark.integration
def test_the_waiting_files_can_be_listed_before_the_answer(
    db: Database, tmp_path: Path
) -> None:
    """An approval names the count, so the scan needs no database or lock."""
    svc = _drain_cards(db, tmp_path, {"a": ("1000", "01"), "b": ("1001", "01")})
    reader = InboxService(db=None, settings=make_inbox_settings(tmp_path))
    pending = svc.pending_dir / "2026-05"

    key = reader.pending_layout_key(pending / "a.pdf")

    assert key is not None
    assert reader.waiting_files(key) == [pending / "a.pdf", pending / "b.pdf"]
    assert reader.waiting_files(key, exclude=pending / "a.pdf") == [pending / "b.pdf"]
    assert _pending_names(svc) == {"a", "b"}


def test_listing_waiting_files_creates_no_inbox_folders(tmp_path: Path) -> None:
    svc = InboxService(db=None, settings=make_inbox_settings(tmp_path))

    assert svc.waiting_files("0" * 16) == []
    assert svc.pending_layout_key(tmp_path / "statement.pdf") is None
    assert not svc.root.exists()


@pytest.mark.integration
def test_a_file_from_outside_the_inbox_finishes_the_waiting_ones(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The answered file may never have been in the inbox; it stays where it is."""
    svc = _drain_cards(db, tmp_path, {"b": ("1001", "01")})
    path = write_credits_first_card_statement_pdf(tmp_path, account_number="1000")
    result = ImportService(db).import_file(
        path, ImportRequest(confirm=True), refresh=False
    )

    finished = svc.finish_confirmed_import(path, result)

    assert finished.archived is None
    assert path.exists()
    assert [(f.filename, f.status) for f in finished.files] == [("b.pdf", "imported")]
