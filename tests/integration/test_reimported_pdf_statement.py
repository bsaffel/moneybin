"""A PDF statement downloaded and imported again counts once.

Banks regenerate a statement's bytes on every download, so the copy arrives
under a new document key while its transaction ids stay the same. These run the
real transforms because the double count only exists in core.
"""

from __future__ import annotations

from collections.abc import Callable, Generator
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.orchestration.refresh import refresh
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.services.categorization import CategorizationService
from moneybin.services.doctor_service import DoctorService
from moneybin.services.import_confirmation import ImportConfirmationRequiredError
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import ImportService
from moneybin.services.transaction_service import TransactionService
from tests.moneybin.db_helpers import ensure_category
from tests.moneybin.pdf_statement_fixtures import write_checking_statement_pdf

pytestmark = pytest.mark.integration


@pytest.fixture()
def pipeline_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Generator[Database, None, None]:
    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"
    path = tmp_path / "reimport.duckdb"
    settings = MagicMock()
    settings.database.path = path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: settings)
    db = Database(path, secret_store=secret_store, read_only=False)
    yield db
    db.close()


@pytest.fixture()
def download(tmp_path: Path) -> Callable[[int], Path]:
    """Return byte-different downloads of one two-transaction statement."""
    original = write_checking_statement_pdf(tmp_path).read_bytes()

    def _download(copy: int) -> Path:
        path = tmp_path / f"download{copy}.pdf"
        path.write_bytes(original + f"\n% download {copy}\n".encode())
        return path

    return _download


def _import(db: Database, path: Path, *, bind_to: str) -> str:
    """Import without a pin, answering the account prompt with ``bind_to``."""
    service = ImportService(db)
    with pytest.raises(ImportConfirmationRequiredError) as gate:
        service.import_file(
            path, ImportRequest(confirm=True), refresh=False, actor_kind="human"
        )
    bindings = {
        p["source_account_key"]: bind_to for p in gate.value.outcome.account_proposals
    }
    result = service.import_file(
        path,
        ImportRequest(confirm=True, account_bindings=bindings),
        refresh=False,
        actor_kind="human",
    )
    assert result.import_id is not None
    return result.import_id


def _import_first(db: Database, path: Path) -> tuple[str, str]:
    """Import a first-contact statement; return its import and account ids."""
    result = ImportService(db).import_file(
        path, ImportRequest(confirm=True), refresh=False, actor_kind="human"
    )
    assert result.import_id is not None
    row = db.execute(
        "SELECT account_id FROM app.account_links WHERE status = 'accepted'"
    ).fetchone()
    assert row is not None
    return result.import_id, str(row[0])


def _core_ids(db: Database) -> set[str]:
    return {
        str(r[0])
        for r in db.execute(
            "SELECT transaction_id FROM core.fct_transactions"
        ).fetchall()
    }


def _core_totals(db: Database) -> tuple[int, Decimal]:
    row = db.execute(
        "SELECT COUNT(*), SUM(amount) FROM core.fct_transactions"
    ).fetchone()
    assert row is not None
    return int(row[0]), row[1]


def _note_ids(db: Database) -> set[str]:
    return {
        str(r[0])
        for r in db.execute(
            "SELECT transaction_id FROM app.transaction_notes"
        ).fetchall()
    }


# The statement holds a -50.00 debit and a +150.00 credit.
_ONCE = (2, Decimal("100.00"))


def test_a_statement_already_stored_twice_is_corrected_with_its_notes(
    pipeline_db: Database, download: Callable[[int], Path]
) -> None:
    """Start from the doubled state, then refresh, then revert the first copy."""
    db = pipeline_db
    first_import, account_id = _import_first(db, download(1))
    refresh(db, steps=["transform"])
    original_ids = _core_ids(db)

    # Transforming without matching is how a statement got stored twice.
    _import(db, download(2), bind_to=account_id)
    refresh(db, steps=["transform"])
    assert _core_totals(db) == (4, Decimal("200.00"))
    notes = TransactionService(db)
    for transaction_id in _core_ids(db):
        notes.add_note(transaction_id, f"note {transaction_id}", actor="cli")

    refresh(db)

    assert _core_totals(db) == _ONCE
    assert _core_ids(db) == original_ids
    assert _note_ids(db) == original_ids
    checks = {r.name: r.status for r in DoctorService(db).run_all().invariants}
    assert checks["dedup_reconciliation"] == "pass"

    ImportService(db).revert_confirmed(first_import, verify=lambda _plan: None)
    refresh(db)

    assert _core_totals(db) == _ONCE
    assert _note_ids(db) == _core_ids(db)


def test_a_pin_that_borrows_an_older_key_counts_once(
    pipeline_db: Database, download: Callable[[int], Path]
) -> None:
    """MB-147: the pin reuses the account's oldest key, not this statement's."""
    db = pipeline_db
    _, account_id = _import_first(db, download(1))
    refresh(db)  # the matcher reads views the first refresh builds
    AccountLinksRepo(db).insert(
        link_id="lnk_older",
        account_id=account_id,
        ref_kind="source_native",
        ref_value=f"pdf_doc_{'a' * 16}",
        source_type="pdf",
        source_origin="document",
        decided_by="user",
        actor="cli",
    )
    db.execute(
        "UPDATE app.account_links SET decided_at = decided_at - INTERVAL 1 DAY "
        "WHERE link_id = 'lnk_older'"
    )

    ImportService(db).import_file(
        download(2),
        ImportRequest(confirm=True, account=account_id),
        refresh=False,
        actor_kind="human",
    )
    keys = db.execute(
        "SELECT COUNT(DISTINCT source_account_key) FROM raw.tabular_transactions"
    ).fetchone()
    assert keys == (2,), "the copies must sit under different keys to test this"
    refresh(db)

    assert _core_totals(db) == _ONCE


def _annotations(db: Database) -> list[tuple[str, str, str, str]]:
    """Each core transaction with its note, tag and category."""
    rows = db.execute(
        """
        SELECT t.transaction_id, n.text, g.tag, c.category
        FROM core.fct_transactions AS t
        JOIN app.transaction_notes AS n USING (transaction_id)
        JOIN app.transaction_tags AS g USING (transaction_id)
        JOIN app.transaction_categories AS tc USING (transaction_id)
        JOIN core.dim_categories AS c ON c.category_id = tc.category_id
        ORDER BY t.transaction_id
        """
    ).fetchall()
    return [(str(r[0]), str(r[1]), str(r[2]), str(r[3])) for r in rows]


def test_revert_then_reimport_keeps_notes_tags_and_categories(
    pipeline_db: Database, download: Callable[[int], Path]
) -> None:
    """The documented way to record balances for an already-imported statement."""
    db = pipeline_db
    first_import, _ = _import_first(db, download(1))
    refresh(db)
    CategorizationService(db).applier.create_category("Kept")
    service = TransactionService(db)
    for transaction_id in _core_ids(db):
        service.add_note(transaction_id, "kept", actor="cli")
        service.add_tags(transaction_id, ["kept"], actor="cli")
        db.begin()
        CategorizationService(db).applier.set_category_in_active_txn(
            transaction_id, category_id=ensure_category(db, "Kept"), actor="cli"
        )
        db.commit()
    before = _annotations(db)
    assert len(before) == 2

    ImportService(db).revert_confirmed(first_import, verify=lambda _plan: None)
    refresh(db)
    assert _core_ids(db) == set()

    ImportService(db).import_file(
        download(1),
        ImportRequest(confirm=True),
        refresh=False,
        actor_kind="human",
    )
    refresh(db)

    assert _annotations(db) == before
