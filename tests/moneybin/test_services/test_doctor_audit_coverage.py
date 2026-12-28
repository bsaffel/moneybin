"""Audit coverage of tables whose ``target_id`` or watermark is not the default.

Each write goes through the repository, so a pass proves the doctor builds the
same ``target_id`` and reads the same clock the repository writes. Dropping the
audit rows then leaves what a write around the repository leaves.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import pytest

from moneybin.database import Database
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.categorization_decisions_repo import (
    CategorizationDecisionsRepo,
)
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.consent_repo import ConsentMode, ConsentRepo
from moneybin.repositories.export_destinations_repo import ExportDestinationsRepo
from moneybin.repositories.manual_investment_transactions_repo import (
    ManualInvestmentTransactionsRepo,
)
from moneybin.repositories.merchant_link_decisions_repo import (
    MerchantLinkDecisionsRepo,
)
from moneybin.repositories.merchant_links_repo import MerchantLinksRepo
from moneybin.repositories.security_link_decisions_repo import (
    SecurityLinkDecisionsRepo,
)
from moneybin.repositories.security_links_repo import SecurityLinksRepo
from moneybin.repositories.transaction_notes_repo import TransactionNotesRepo
from moneybin.repositories.transaction_splits_repo import TransactionSplitsRepo
from moneybin.repositories.transaction_tags_repo import TransactionTagsRepo
from moneybin.services.doctor_service import DoctorService
from moneybin.services.investment_service import InvestmentService
from tests.moneybin.db_helpers import (
    create_core_tables,
    link_dim_accounts,
    name_account,
)


def _consent(db: Database) -> None:
    repo = ConsentRepo(db)
    repo.grant(
        feature_category="smart-import-parsing",
        backend="example",
        consent_mode=ConsentMode.PERSISTENT,
        grant_prompt="ok?",
        actor="cli",
    )
    repo.revoke(feature_category="smart-import-parsing", backend="example", actor="cli")


def _categorization_decision(db: Database) -> None:
    CategorizationDecisionsRepo(db).ensure_pending("txn1", actor="cli")


def _category_source(db: Database) -> None:
    CategorySourceMapRepo(db).upsert(
        source_type="csv",
        source_origin="sheet",
        category="Food",
        subcategory=None,
        category_id=None,
        actor="cli",
    )


def _export_destination(db: Database) -> None:
    ExportDestinationsRepo(db).set_local(
        name="backup", local_path=Path.home() / "exports", actor="cli"
    )


def _merchant_link(db: Database) -> None:
    repo = MerchantLinksRepo(db)
    repo.insert(
        link_id="link1",
        merchant_id="m1",
        ref_kind="merchant_entity_id",
        ref_value="ref1",
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    repo.repoint(link_id="link1", new_merchant_id="m2", decided_by="user", actor="cli")


def _merchant_link_decision(db: Database) -> None:
    repo = MerchantLinkDecisionsRepo(db)
    repo.insert(
        decision_id="d1",
        ref_kind="merchant_entity_id",
        ref_value="ref1",
        source_type="plaid",
        candidate_merchant_id="m1",
        confidence_score=0.5,
        match_signals={},
        decided_by="auto",
        actor="system",
    )
    repo.update_status("d1", status="rejected", decided_by="user", actor="cli")


def _security_link(db: Database) -> None:
    repo = SecurityLinksRepo(db)
    repo.insert(
        link_id="link1",
        security_id="s1",
        ref_kind="plaid_security_id",
        ref_value="ref1",
        source_type="plaid",
        decided_by="auto",
        actor="system",
    )
    repo.reverse(link_id="link1", reversed_by="user", actor="cli")


def _security_link_decision(db: Database) -> None:
    repo = SecurityLinkDecisionsRepo(db)
    repo.insert(
        decision_id="d1",
        ref_kind="plaid_security_id",
        ref_value="ref1",
        source_type="plaid",
        candidate_security_id="s1",
        actor="system",
    )
    repo.update_status("d1", status="rejected", decided_by="user", actor="cli")


def _note(db: Database) -> None:
    repo = TransactionNotesRepo(db)
    repo.add(transaction_id="txn1", note_id="n1", text="first", actor="cli")
    repo.edit(note_id="n1", text="second", actor="cli")


def _split(db: Database) -> None:
    TransactionSplitsRepo(db).insert(
        split_id="s1",
        transaction_id="txn1",
        amount=Decimal("5.00"),
        category=None,
        subcategory=None,
        category_id=None,
        note=None,
        ord=0,
        actor="cli",
    )


def _tag(db: Database) -> None:
    repo = TransactionTagsRepo(db)
    repo.add(transaction_id="txn1", tag="travel", actor="cli")
    repo.rename_row(
        transaction_id="txn1", old_tag="travel", new_tag="trip", actor="cli"
    )
    repo.repoint_transaction(
        old_transaction_id="txn1", new_transaction_id="txn2", actor="system"
    )


def _manual_investment(db: Database) -> None:
    create_core_tables(db)
    db.execute("INSERT INTO core.dim_accounts (account_id) VALUES ('acct1')")
    name_account(db, "acct1", "Brokerage")
    link_dim_accounts(db, "acct1")
    # The rebuild that follows the audited write is not under test.
    with patch.object(InvestmentService, "_materialize_recorded", return_value=[]):
        InvestmentService(db).record_event(
            account_ref="acct1",
            security_ref=None,
            type_="interest",
            subtype=None,
            trade_date=date(2026, 1, 2),
            quantity=None,
            price=None,
            amount=Decimal("5.00"),
            fees=None,
            acquired=None,
            basis=None,
            currency_code="USD",
            description=None,
            actor="cli",
            created_by="cli",
        )


_WRITES: dict[type[BaseRepo], Callable[[Database], None]] = {
    CategorizationDecisionsRepo: _categorization_decision,
    CategorySourceMapRepo: _category_source,
    ConsentRepo: _consent,
    ExportDestinationsRepo: _export_destination,
    ManualInvestmentTransactionsRepo: _manual_investment,
    MerchantLinkDecisionsRepo: _merchant_link_decision,
    MerchantLinksRepo: _merchant_link,
    SecurityLinkDecisionsRepo: _security_link_decision,
    SecurityLinksRepo: _security_link,
    TransactionNotesRepo: _note,
    TransactionSplitsRepo: _split,
    TransactionTagsRepo: _tag,
}


@pytest.mark.parametrize("repo", list(_WRITES), ids=lambda cls: cls.table_ref.name)
def test_audit_coverage_tells_audited_rows_from_unaudited(
    db: Database, repo: type[BaseRepo]
) -> None:
    _WRITES[repo](db)
    doctor = DoctorService(db)
    audited = doctor._run_app_audit_coverage(repo)  # pyright: ignore[reportPrivateUsage]

    db.execute("DELETE FROM app.audit_log")
    unaudited = doctor._run_app_audit_coverage(repo)  # pyright: ignore[reportPrivateUsage]

    assert audited.status == "pass", audited
    assert unaudited.status == "fail"
    assert unaudited.affected_ids
