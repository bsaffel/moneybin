"""A pending match must not outlive the Plaid row it names (MB-322).

Built on the shipped raw -> prep -> core chain and driven through a real
``SyncService.pull``: hand-written ``int_transactions__unioned`` rows always
agree with the decision, which is how a match naming a deleted id went unseen.
"""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import replace
from datetime import date
from unittest.mock import MagicMock, patch

import pytest

from moneybin.cli.commands.interactive_review import load_items, run_review
from moneybin.cli.utils import get_terminal_policy
from moneybin.connectors.sync_models import PlaidSyncDataResponse
from moneybin.database import Database
from moneybin.extractors.plaid import PlaidExtractor
from moneybin.matching.persistence import get_match_decision, get_rejected_pairs
from moneybin.metrics.registry import PENDING_MATCHES_RETIRED_TOTAL
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.services.audit_service import AuditService
from moneybin.services.matching_service import MatchingService
from moneybin.services.sync_service import SyncService
from tests.moneybin.matching.test_transaction_id_alias_healing import (
    _load_ofx_row,  # pyright: ignore[reportPrivateUsage]  # shared raw-row writer
    pipeline_db,  # noqa: F401  # pyright: ignore[reportUnusedImport]  # pytest fixture
)
from tests.moneybin.test_services.test_sync_service import (
    _set_v2_job,  # pyright: ignore[reportPrivateUsage]  # shared broker payload stub
    sync_data,  # noqa: F401  # pyright: ignore[reportUnusedImport]  # pytest fixture
)

_PENDING_ID = "txn_003"
_POSTED_ID = "txn_003_posted"


def _pull(db: Database, payload: PlaidSyncDataResponse, label: str) -> None:
    client = MagicMock()
    _set_v2_job(client, payload, job_label=label)
    SyncService(client=client, db=db, loader=PlaidExtractor(db)).pull(refresh=False)


def _pending_plaid_ids(db: Database) -> list[str]:
    return [
        str(row[0])
        for row in db.execute(
            """
            SELECT CASE WHEN source_type_a = 'plaid' THEN source_transaction_id_a
                        ELSE source_transaction_id_b END
            FROM app.match_decisions WHERE match_status = 'pending'
            """
        ).fetchall()
    ]


@pytest.fixture()
def synced_db(
    pipeline_db: Database,  # noqa: F811  # pytest fixture injection
    sync_data: PlaidSyncDataResponse,  # noqa: F811  # pytest fixture injection
) -> Database:
    """One sync plus an OFX row that the matcher queues against Plaid's pending row."""
    db = pipeline_db
    # The account resolver reads a label column the shared stub omits.
    db.execute(
        "CREATE OR REPLACE VIEW prep.int_accounts__merged AS SELECT *, "
        "NULL::TEXT AS account_label, "
        "NULL::TIMESTAMPTZ AS account_type_changed_at, "
        "NULL::TIMESTAMPTZ AS account_subtype_changed_at FROM core.dim_accounts"
    )
    _pull(db, sync_data.model_copy(update={"removed_transactions": []}), "first")
    row = db.execute(
        "SELECT account_id FROM app.account_links "
        "WHERE ref_value = 'acc_chase_check' AND status = 'accepted'"
    ).fetchone()
    assert row is not None
    account_id = row[0]
    db.execute(
        "UPDATE app.account_links SET account_id = ? WHERE source_type = 'ofx'",
        [account_id],
    )
    # dim_accounts is a stub table here; a transform would add the new account.
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, currency_code) VALUES (?, 'USD')",
        [account_id],
    )
    _load_ofx_row(
        db,
        source_transaction_id="fit_1",
        import_id="imp_ofx",
        description="Hardware Store",
        amount="-12.99",
        txn_date=date(2026, 4, 8),
    )
    MatchingService(db).run(actor="system")
    assert _pending_plaid_ids(db) == [_PENDING_ID]
    return db


def _sync_removal(
    db: Database, payload: PlaidSyncDataResponse, *, posted: bool
) -> None:
    """Remove the pending row, optionally posting it under a new id."""
    original = next(
        row for row in payload.transactions if row.transaction_id == _PENDING_ID
    )
    replacement = original.model_copy(
        update={
            "transaction_id": _POSTED_ID,
            "pending": False,
            "pending_transaction_id": _PENDING_ID,
        }
    )
    _pull(
        db,
        payload.model_copy(
            update={
                "transactions": [replacement] if posted else [],
                "removed_transactions": [_PENDING_ID],
            }
        ),
        "second",
    )


@pytest.mark.parametrize(
    "posted", [False, True], ids=["removed", "posted-under-new-id"]
)
def test_sync_removal_retires_the_match_and_review_reaches_every_queue(
    synced_db: Database,
    sync_data: PlaidSyncDataResponse,  # noqa: F811  # pytest fixture injection
    posted: bool,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db = synced_db
    match_id = str(MatchingService(db).get_pending()[0]["match_id"])
    before = PENDING_MATCHES_RETIRED_TOTAL._value.get()  # type: ignore[attr-defined]  # prometheus test read

    _sync_removal(db, sync_data, posted=posted)

    # The sync itself retires it: nothing waits for the refresh.
    assert _pending_plaid_ids(db) == []
    retired = get_match_decision(db, match_id)
    assert retired is not None
    assert (retired["match_status"], retired["decided_by"]) == ("rejected", "system")
    event = AuditService(db).list_events(
        target_table="match_decisions", target_id=match_id, limit=1
    )[0]
    assert event.action == "match_decision.retire_pending"
    assert event.after_value is not None
    assert "removed" in event.after_value["match_reason"]
    assert PENDING_MATCHES_RETIRED_TOTAL._value.get() == before + 1  # type: ignore[attr-defined]  # prometheus test read

    MatchingService(db).run(actor="system")
    assert _pending_plaid_ids(db) == ([_POSTED_ID] if posted else [])

    AccountLinkDecisionsRepo(db).insert(
        decision_id="link-decision",
        provisional_account_id="provisional",
        candidate_account_id="candidate",
        confidence_score=0.8,
        match_signals={"signal": "institution_last4", "value": "synthetic"},
        decided_by="auto",
        actor="test",
    )
    with (
        patch(
            "moneybin.cli.commands.interactive_review.get_database",
            return_value=nullcontext(db),
        ),
        patch(
            "moneybin.cli.commands.interactive_review.choose_required",
            return_value="skip",
        ),
    ):
        queues = {item.queue for item in load_items("all")}
        run_review("all", 50, replace(get_terminal_policy(), interactive=True))
    assert {"categorize", "account-links"} <= queues
    assert ("matches" in queues) is posted
    assert "complete" in capsys.readouterr().out


def test_match_run_retires_matches_stranded_by_an_earlier_sync(
    synced_db: Database,
) -> None:
    """A queue that went stale before this shipped is repaired by the next refresh."""
    db = synced_db
    db.execute(
        "DELETE FROM raw.plaid_transactions WHERE transaction_id = ?", [_PENDING_ID]
    )
    service = MatchingService(db)
    assert (service.count_pending(), service.count_unavailable()) == (0, 1)
    assert service.get_pending() == []

    service.run(actor="system")

    assert _pending_plaid_ids(db) == []
    assert service.count_unavailable() == 0


def test_a_system_retirement_does_not_block_a_returning_transaction(
    synced_db: Database,
    sync_data: PlaidSyncDataResponse,  # noqa: F811  # pytest fixture injection
) -> None:
    """Nobody rejected the pair, so it is proposed again if Plaid re-serves the id."""
    db = synced_db
    _sync_removal(db, sync_data, posted=False)
    assert get_rejected_pairs(db) == []

    _pull(db, sync_data.model_copy(update={"removed_transactions": []}), "third")
    MatchingService(db).run(actor="system")

    assert _pending_plaid_ids(db) == [_PENDING_ID]


def test_rolled_back_sync_keeps_the_match(
    synced_db: Database,
    sync_data: PlaidSyncDataResponse,  # noqa: F811  # pytest fixture injection
) -> None:
    db = synced_db
    with (
        patch(
            "moneybin.services.sync_service.SyncJobStateRepo.ensure",
            side_effect=RuntimeError("synthetic failure"),
        ),
        pytest.raises(RuntimeError, match="synthetic failure"),
    ):
        _sync_removal(db, sync_data, posted=False)
    assert _pending_plaid_ids(db) == [_PENDING_ID]


def test_reverted_import_leaves_the_match_pending_but_out_of_the_queue(
    synced_db: Database, capsys: pytest.CaptureFixture[str]
) -> None:
    """Re-importing the file brings the row back, so only Plaid removals retire."""
    db = synced_db
    db.execute("DELETE FROM raw.ofx_transactions")
    service = MatchingService(db)
    service.run(actor="system")
    assert _pending_plaid_ids(db) == [_PENDING_ID]
    assert (service.count_pending(), service.count_unavailable()) == (0, 1)
    assert service.preview_pending(limit=10).ids == ()
    assert service.count_pending_dedup_groups() == 0

    with (
        patch(
            "moneybin.cli.commands.interactive_review.get_database",
            return_value=nullcontext(db),
        ),
        patch(
            "moneybin.cli.commands.interactive_review.choose_required",
            return_value="skip",
        ),
    ):
        run_review("matches", 5, replace(get_terminal_policy(), interactive=True))
    captured = capsys.readouterr()
    assert "Unavailable matches" in captured.out
    assert "moneybin refresh" in captured.err


def test_retire_pending_refuses_a_decided_match(synced_db: Database) -> None:
    db = synced_db
    match_id = str(MatchingService(db).get_pending()[0]["match_id"])
    repo = MatchDecisionsRepo(db)
    repo.update_status(match_id, status="accepted", decided_by="user", actor="cli")
    with pytest.raises(ValueError, match="only a pending"):
        repo.retire_pending(match_id, reason="gone", actor="system")
