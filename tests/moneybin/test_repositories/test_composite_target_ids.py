"""An undo is recorded under the same ``target_id`` as the change it reverses.

``UndoService`` refuses to undo a change when a later one touched the same row,
and it finds the later one by ``target_id``. A composite-key repo whose undo rows
carry a different id defeats that guard, so every one is exercised here.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from decimal import Decimal

import pytest

from moneybin.database import Database
from moneybin.repositories import concrete_repo_classes
from moneybin.repositories.balance_assertions_repo import BalanceAssertionsRepo
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.exchange_rate_repo import ExchangeRateOverridesRepo
from moneybin.repositories.security_price_repo import SecurityPriceRepo
from moneybin.repositories.transaction_tags_repo import TransactionTagsRepo
from moneybin.services.audit_service import AuditEvent

_DAY = date(2026, 5, 1)

_WRITES: dict[type[BaseRepo], tuple[Callable[[Database], AuditEvent], str]] = {
    BalanceAssertionsRepo: (
        lambda db: BalanceAssertionsRepo(db).set(
            "acct_a", _DAY, balance=Decimal("100.00"), notes=None, actor="cli"
        ),
        "acct_a|2026-05-01",
    ),
    CategorySourceMapRepo: (
        lambda db: CategorySourceMapRepo(db).upsert(
            source_type="csv",
            source_origin="sheet",
            category="Food",
            subcategory="Coffee",
            category_id="cat1",
            actor="cli",
        ),
        "csv:sheet:Food:Coffee",
    ),
    ExchangeRateOverridesRepo: (
        lambda db: ExchangeRateOverridesRepo(db).set(
            "USD", "EUR", _DAY, rate=Decimal("0.93"), note=None, actor="cli"
        ),
        "USD|EUR|2026-05-01",
    ),
    SecurityPriceRepo: (
        lambda db: SecurityPriceRepo(db).set(
            "sec1", _DAY, "USD", close=Decimal("10"), note=None, actor="cli"
        ),
        "sec1|2026-05-01|USD",
    ),
    TransactionTagsRepo: (
        lambda db: TransactionTagsRepo(db).add(
            transaction_id="txn1", tag="travel", actor="cli"
        ),
        "txn1:travel",
    ),
}

# One audit row covers a disposal's whole selection set, so the lot is not in
# the id; its own tests cover undo.
_NOT_ROW_KEYED = {"LotSelectionsRepo"}


def test_every_composite_key_repo_is_exercised() -> None:
    composite = {
        cls.__name__ for cls in concrete_repo_classes() if len(cls.pk_columns) > 1
    }
    assert composite - _NOT_ROW_KEYED == {cls.__name__ for cls in _WRITES}


@pytest.mark.parametrize("repo", list(_WRITES), ids=lambda cls: cls.__name__)
def test_undo_keeps_the_forward_target_id(db: Database, repo: type[BaseRepo]) -> None:
    write, target_id = _WRITES[repo]
    event = write(db)
    assert event.target_id == target_id

    undo = repo(db).undo_event(event, actor="cli")

    assert undo is not None
    assert undo.target_id == target_id
