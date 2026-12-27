"""Integration test: InboxService routes PDFs through the sync drain.

Confirms that a PDF dropped in the inbox folder is picked up by
InboxService.sync(), imported via ImportService._import_pdf(), and moved
to processed/YYYY-MM/ on success — without requiring any allowlist change
in the inbox layer (_classify accepts every regular file).
"""

from __future__ import annotations

import errno
import shutil
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import duckdb
import pytest
import yaml
from prometheus_client import REGISTRY

import moneybin.extractors.pdf.bridge as bridge_mod
from moneybin.database import Database
from moneybin.orchestration.refresh import RefreshResult
from moneybin.privacy.disclosure import host_for_recipient_name
from moneybin.services.consent_service import ConsentService
from moneybin.services.import_confirmation import ImportConfirmationRequiredError
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportResult, ImportService
from moneybin.services.inbox_service import InboxService
from moneybin.tables import (
    ACCOUNT_LINKS,
    AUDIT_LOG,
    IMPORT_LOG,
    PDF_SEEDS,
    TABULAR_TRANSACTIONS,
    TableRef,
)
from tests.moneybin.pdf_disclosure_helpers import (
    drain_cards_into_pending as _drain_cards,
)
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings
from tests.moneybin.pdf_statement_fixtures import (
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
) -> tuple[Path, ImportResult]:
    """Answer one pending file's sign question, as a surface does."""
    path = svc.pending_dir / "2026-05" / f"{name}.pdf"
    request = ImportRequest(confirm=sign is None, sign=sign, save_format=save_format)
    return path, ImportService(db).import_file(path, request, refresh=False)


def _pending_names(svc: InboxService) -> set[str]:
    return {p.stem for p in svc.pending_dir.rglob("*.pdf")}


def _sidecar(svc: InboxService, name: str) -> dict[str, object]:
    path = svc.pending_dir / "2026-05" / f"{name}.pdf.pending.yml"
    return yaml.safe_load(path.read_text())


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
    before = REGISTRY.get_sample_value("moneybin_import_files_per_answer_sum") or 0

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
    after = REGISTRY.get_sample_value("moneybin_import_files_per_answer_sum")
    assert after == before + 35


@pytest.mark.integration
def test_a_retried_statement_of_the_same_card_never_mints_a_second_account(
    db: Database, tmp_path: Path, refresh_runs: MagicMock
) -> None:
    """The confirmed card is not refreshed yet, and its siblings still see it."""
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
