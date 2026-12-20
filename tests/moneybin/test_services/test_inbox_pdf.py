"""Integration test: InboxService routes PDFs through the sync drain.

Confirms that a PDF dropped in the inbox folder is picked up by
InboxService.sync(), imported via ImportService._import_pdf(), and moved
to processed/YYYY-MM/ on success — without requiring any allowlist change
in the inbox layer (_classify accepts every regular file).
"""

from __future__ import annotations

import shutil
from collections.abc import Callable
from pathlib import Path

import pytest
import yaml

import moneybin.extractors.pdf.bridge as bridge_mod
from moneybin.database import Database
from moneybin.privacy.disclosure import host_for_recipient_name
from moneybin.services.consent_service import ConsentService
from moneybin.services.import_service import ImportService
from moneybin.services.inbox_service import InboxService
from moneybin.tables import AUDIT_LOG, IMPORT_LOG, PDF_SEEDS, TableRef
from tests.moneybin.pdf_disclosure_helpers import make_inbox_settings
from tests.moneybin.pdf_statement_fixtures import (
    write_debit_credit_statement_pdf,
    write_european_statement_pdf,
    write_holdings_pdf,
)


@pytest.mark.integration
@pytest.mark.parametrize(
    "write_pdf", [write_holdings_pdf, write_european_statement_pdf]
)
def test_inbox_processes_pdf(
    db: Database, tmp_path: Path, write_pdf: Callable[[Path], Path]
) -> None:
    """A PDF assisted extraction can't help still seeds and moves to processed/."""
    year_month = "2026-05"
    svc = InboxService(db=db, settings=make_inbox_settings(tmp_path))
    svc.ensure_layout()

    source = write_pdf(tmp_path)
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
    processed_path = svc.processed_dir / year_month / source.name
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
    assert _count(db, IMPORT_LOG) == 0


def test_human_import_of_underivable_statement_seeds_and_reports_reason(
    db: Database, tmp_path: Path
) -> None:
    """A person's own import keeps the seed fallback and learns why it seeded."""
    result = ImportService(db).import_file(
        write_debit_credit_statement_pdf(tmp_path), refresh=False
    )

    assert _count(db, PDF_SEEDS) > 0
    assert result.details["route_reason"] == "transaction_table_underivable"
