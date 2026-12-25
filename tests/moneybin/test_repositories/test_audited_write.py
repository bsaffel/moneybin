"""Every method on ``BaseRepo._audited_write`` / ``_audited_delete`` undoes cleanly.

One contract, checked for each method that uses the shared helpers: one audit
row, whose images are the stored row before and after, and an undo and redo that
put the table back exactly.
"""

# pyright: reportPrivateUsage=false

from __future__ import annotations

from collections.abc import Callable
from datetime import date
from decimal import Decimal
from typing import Any

import pytest

from moneybin.database import Database
from moneybin.repositories.balance_assertions_repo import BalanceAssertionsRepo
from moneybin.repositories.base import BaseRepo
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.repositories.categorization_rules_repo import CategorizationRulesRepo
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.exchange_rate_repo import ExchangeRateOverridesRepo
from moneybin.repositories.imports_repo import ImportsRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.repositories.pdf_formats_repo import PdfFormatsRepo
from moneybin.repositories.proposed_rules_repo import ProposedRulesRepo
from moneybin.repositories.rule_conflicts_repo import RuleConflictsRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.repositories.security_price_repo import SecurityPriceRepo
from moneybin.repositories.tabular_formats_repo import TabularFormatsRepo
from moneybin.repositories.transaction_categories_repo import TransactionCategoriesRepo
from moneybin.repositories.transaction_notes_repo import TransactionNotesRepo
from moneybin.repositories.transaction_splits_repo import TransactionSplitsRepo
from moneybin.repositories.transaction_tags_repo import TransactionTagsRepo
from moneybin.repositories.user_categories_repo import (
    CategoryOverridesRepo,
    UserCategoriesRepo,
)
from moneybin.repositories.user_merchants_repo import UserMerchantsRepo
from moneybin.repositories.user_reports_repo import UserReportsRepo
from moneybin.services.audit_service import AuditEvent

type Table = dict[tuple[Any, ...], dict[str, Any]]

#: One write. Receives the ``target_id`` the scenario's first write produced.
type Step = Callable[[Any, str], AuditEvent | None]

_RULE: dict[str, Any] = {
    "name": "Coffee",
    "merchant_pattern": "COFFEE",
    "match_type": "contains",
    "min_amount": Decimal("1.00"),
    "max_amount": None,
    "account_id": None,
    "category": "Food & Drink",
    "subcategory": "Coffee",
    "category_id": None,
    "priority": 10,
    "actor": "cli",
}


def _propose(repo: ProposedRulesRepo, _: str) -> AuditEvent:
    return repo.insert(
        merchant_pattern="COFFEE",
        match_type="contains",
        category="Food & Drink",
        subcategory="Coffee",
        category_id=None,
        status="pending",
        sample_txn_ids=["txn_1", "txn_2"],
        actor="system",
    )


def _conflict(repo: RuleConflictsRepo, _: str) -> AuditEvent:
    return repo.set(
        conflict_id="conflict_1",
        matcher_digest="digest",
        existing_rule_id="rule_1",
        existing_rule_updated_at="2026-01-01T00:00:00Z",
        existing_name="Coffee",
        existing_category="Food & Drink",
        existing_subcategory=None,
        existing_priority=10,
        proposed_name="Cafes",
        proposed_merchant_pattern="COFFEE",
        proposed_match_type="contains",
        proposed_min_amount=Decimal("1.00"),
        proposed_max_amount=None,
        proposed_account_id=None,
        proposed_category="Dining",
        proposed_subcategory=None,
        proposed_priority=20,
        proposed_created_by="user",
        actor="cli",
    )


_TABULAR_FORMAT: dict[str, Any] = {
    "name": "checking",
    "institution_name": "Example Bank",
    "file_type": "csv",
    "delimiter": ",",
    "encoding": "utf-8",
    "skip_rows": 0,
    "sheet": None,
    "header_signature": ["Date", "Amount"],
    "field_mapping": {"amount": "Amount"},
    "sign_convention": "negative_is_expense",
    "date_format": "%Y-%m-%d",
    "number_format": "us",
    "skip_trailing_patterns": None,
    "multi_account": False,
    "source": "detected",
    "times_used": 1,
    "last_used_at": None,
    "actor": "cli",
}

_PRICE = ("sec_1", date(2026, 1, 2))
_RATE = ("EUR", "USD", date(2026, 1, 2))


def _match(repo: MatchDecisionsRepo, _: str) -> AuditEvent:
    return repo.insert(
        match_id="match_1",
        source_transaction_id_a="a",
        source_type_a="csv",
        source_origin_a="one",
        source_transaction_id_b="b",
        source_type_b="ofx",
        source_origin_b="two",
        account_id="acct_1",
        confidence_score=0.9,
        match_signals={"date_distance": 0},
        match_status="pending",
        decided_by="auto",
        actor="system",
    )


SCENARIOS: dict[str, tuple[type[BaseRepo], list[Step]]] = {
    "balance_assertions": (
        BalanceAssertionsRepo,
        [
            lambda r, _: r.set(
                "acct_a",
                date(2026, 5, 1),
                balance=Decimal("100.00"),
                notes=None,
                actor="cli",
            ),
            lambda r, _: r.set(
                "acct_a",
                date(2026, 5, 1),
                balance=Decimal("90.00"),
                notes="checked",
                actor="cli",
            ),
            lambda r, _: r.delete("acct_a", date(2026, 5, 1), actor="cli"),
        ],
    ),
    "budgets": (
        BudgetsRepo,
        [
            lambda r, _: r.insert(
                category="Groceries",
                category_id=None,
                monthly_amount=Decimal("400.00"),
                start_month="2026-01",
                actor="cli",
            ),
            lambda r, id_: r.update(
                id_, monthly_amount=Decimal("450.50"), category_id="c1", actor="cli"
            ),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "categorization_rules": (
        CategorizationRulesRepo,
        [
            lambda r, _: r.insert(**_RULE, created_by="user"),
            lambda r, id_: r.deactivate(id_, actor="cli", context={"reason": "test"}),
            lambda r, id_: r.set_target(id_, **_RULE | {"priority": 5}),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "category_overrides": (
        CategoryOverridesRepo,
        [
            lambda r, _: r.set_active("c1", is_active=False, actor="cli"),
            lambda r, id_: r.set_active(id_, is_active=True, actor="cli"),
        ],
    ),
    "category_source_map": (
        CategorySourceMapRepo,
        [
            lambda r, _: r.upsert(
                source_type="csv",
                source_origin="one",
                category="Eats",
                subcategory=None,
                category_id="c1",
                actor="cli",
            ),
            lambda r, _: r.upsert(
                source_type="csv",
                source_origin="one",
                category="Eats",
                subcategory=None,
                category_id=None,
                actor="cli",
            ),
            lambda r, _: r.delete(
                source_type="csv",
                source_origin="one",
                source_category_code="Eats",
                actor="cli",
            ),
        ],
    ),
    "exchange_rate_overrides": (
        ExchangeRateOverridesRepo,
        [
            lambda r, _: r.set(*_RATE, rate=Decimal("1.1"), note=None, actor="cli"),
            lambda r, _: r.set(*_RATE, rate=Decimal("1.2"), note="bank", actor="cli"),
            lambda r, _: r.delete(*_RATE, actor="cli"),
        ],
    ),
    "imports": (
        ImportsRepo,
        [
            lambda r, _: r.set("import_1", labels=["tax"], actor="cli"),
            lambda r, id_: r.set(id_, labels=["tax", "2026"], actor="mcp"),
        ],
    ),
    "match_decisions_reversed": (
        MatchDecisionsRepo,
        [
            _match,
            lambda r, id_: r.update_status(
                id_, status="accepted", decided_by="user", actor="cli"
            ),
            lambda r, id_: r.reverse(id_, reversed_by="user", actor="cli"),
        ],
    ),
    "match_decisions_retired": (
        MatchDecisionsRepo,
        [
            _match,
            lambda r, id_: r.retire_pending(id_, reason="gone", actor="system"),
        ],
    ),
    "pdf_formats": (
        PdfFormatsRepo,
        [
            lambda r, _: r.save_new(
                "statement",
                {"rows": 1},
                fingerprint={"producer": "x"},
                institution_name="Example Bank",
                document_kind="statement",
                front_end="text",
                routing="transactions",
                actor="cli",
            ),
            lambda r, id_: r.bump_version(
                id_, {"rows": 2}, reason="layout", actor="cli"
            ),
        ],
    ),
    "proposed_rules_approved": (
        ProposedRulesRepo,
        [
            _propose,
            lambda r, id_: r.reinforce(
                id_,
                trigger_count=2,
                sample_txn_ids=["txn_3"],
                status="pending",
                category_id="c1",
                actor="system",
            ),
            lambda r, id_: r.mark_approved(id_, rule_id="rule_1", actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "proposed_rules_rejected": (
        ProposedRulesRepo,
        [_propose, lambda r, id_: r.mark_rejected(id_, actor="cli")],
    ),
    "proposed_rules_superseded": (
        ProposedRulesRepo,
        [_propose, lambda r, id_: r.supersede(id_, actor="system")],
    ),
    "rule_conflicts": (
        RuleConflictsRepo,
        [
            _conflict,
            lambda r, id_: r.resolve(
                id_, resolution="cancel", resolved_rule_id=None, actor="cli"
            ),
            _conflict,
            lambda r, _: r.prune_stale(
                "rule_1", keep_updated_at="2026-02-01T00:00:00Z", actor="cli"
            )[0],
        ],
    ),
    "securities": (
        SecuritiesRepo,
        [
            lambda r, _: r.upsert(
                security_id="sec_1",
                name="Example",
                security_type="equity",
                created_by="plaid",
                actor="system",
            ),
            lambda r, id_: r.upsert(
                security_id=id_,
                name="Example Inc",
                security_type="equity",
                created_by="plaid",
                actor="cli",
            ),
            lambda r, id_: r.delete(id_, actor="system"),
        ],
    ),
    "security_price_overrides": (
        SecurityPriceRepo,
        [
            lambda r, _: r.set(
                *_PRICE,
                quote_currency="USD",
                close=Decimal("10"),
                note=None,
                actor="cli",
            ),
            lambda r, _: r.set(
                *_PRICE,
                quote_currency="USD",
                close=Decimal("11"),
                note="x",
                actor="cli",
            ),
            lambda r, _: r.delete(*_PRICE, quote_currency="USD", actor="cli"),
        ],
    ),
    "tabular_formats": (
        TabularFormatsRepo,
        [
            lambda r, _: r.set(**_TABULAR_FORMAT),
            lambda r, _: r.set(**_TABULAR_FORMAT | {"skip_trailing_patterns": ["T"]}),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "transaction_categories": (
        TransactionCategoriesRepo,
        [
            lambda r, _: r.set(
                "txn_1",
                category="Food & Drink",
                subcategory=None,
                category_id=None,
                categorized_by="user",
                actor="cli",
            ),
            lambda r, id_: r.clear(id_, actor="cli"),
        ],
    ),
    "transaction_notes": (
        TransactionNotesRepo,
        [
            lambda r, _: r.add(
                transaction_id="txn_1", note_id="note_1", text="a", actor="cli"
            ),
            lambda r, id_: r.edit(note_id=id_, text="b", actor="cli"),
            lambda r, id_: r.repoint_transaction(
                old_transaction_id="txn_1", new_transaction_id="txn_2", actor="system"
            )[0],
            lambda r, id_: r.delete(note_id=id_, actor="cli"),
        ],
    ),
    "transaction_splits": (
        TransactionSplitsRepo,
        [
            lambda r, _: r.insert(
                split_id="split_1",
                transaction_id="txn_1",
                amount=Decimal("-5.00"),
                category="Food & Drink",
                subcategory=None,
                category_id=None,
                note=None,
                ord=0,
                actor="cli",
            ),
            lambda r, _: r.repoint_transaction(
                old_transaction_id="txn_1", new_transaction_id="txn_2", actor="system"
            )[0],
            lambda r, id_: r.delete(split_id=id_, actor="cli"),
        ],
    ),
    "transaction_tags": (
        TransactionTagsRepo,
        [
            lambda r, _: r.add(transaction_id="txn_1", tag="tax", actor="cli"),
            lambda r, _: r.rename_row(
                transaction_id="txn_1", old_tag="tax", new_tag="taxes", actor="cli"
            ),
            lambda r, _: r.remove(transaction_id="txn_1", tag="taxes", actor="cli"),
        ],
    ),
    "user_categories": (
        UserCategoriesRepo,
        [
            lambda r, _: r.insert(category="Hobbies", description="Fun", actor="cli"),
            lambda r, id_: r.update_active(id_, is_active=False, actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "user_merchants": (
        UserMerchantsRepo,
        [
            lambda r, _: r.insert(
                raw_pattern=None,
                match_type="oneOf",
                canonical_name="Cafe",
                category="Food & Drink",
                subcategory=None,
                category_id=None,
                created_by="user",
                exemplars=["CAFE 1"],
                actor="cli",
            ),
            lambda r, id_: r.append_exemplar(id_, "CAFE 2", actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
    "user_reports": (
        UserReportsRepo,
        [
            lambda r, _: r.create(
                name="Totals",
                query_sql="SELECT 1 AS n",
                semantics={},
                params=[{"name": "month"}],
                actor="cli",
            ),
            lambda r, id_: r.set(id_, name="Sums", is_active=False, actor="cli"),
            lambda r, id_: r.delete(id_, actor="cli"),
        ],
    ),
}


def _table(repo: BaseRepo) -> Table:
    """The whole live table by primary key, as audit images would record it."""
    cursor = repo._db.execute(f"SELECT * FROM {repo.table_ref.full_name}")  # noqa: S608  # TableRef constant
    names = [column[0] for column in cursor.description or []]
    rows = [
        dict(zip(names, values, strict=True)) | _decoded(repo, names, values)
        for values in cursor.fetchall()
    ]
    return {
        tuple(row[pk] for pk in repo.pk_columns): repo._serialize_for_audit(row) or {}
        for row in rows
    }


def _decoded(
    repo: BaseRepo, names: list[str], values: tuple[Any, ...]
) -> dict[str, Any]:
    by_name = dict(zip(names, values, strict=True))
    return repo._decode_row(tuple(by_name[column] for column in repo.columns))


def _changed(old: Table, new: Table) -> tuple[Any, Any]:
    """The one row that differs, as (before, after)."""
    before = [row for key, row in old.items() if new.get(key) != row]
    after = [row for key, row in new.items() if old.get(key) != row]
    assert len(before) <= 1 and len(after) <= 1
    return (before or [None])[0], (after or [None])[0]


@pytest.mark.unit
@pytest.mark.parametrize("name", SCENARIOS)
def test_each_write_is_audited_and_undoable(db: Database, name: str) -> None:
    repo_type, steps = SCENARIOS[name]
    repo = repo_type(db)
    target_id = ""
    for step in steps:
        old = _table(repo)
        audited = _audit_count(db)
        event = step(repo, target_id)
        assert event is not None
        target_id = target_id or str(event.target_id)
        new = _table(repo)

        assert _audit_count(db) == audited + 1
        assert (event.before_value, event.after_value) == _changed(old, new)
        assert event.target_id == repo._row_target_id(
            event.after_value or event.before_value or {}
        )

        undo = repo.undo_event(event, actor="cli")
        assert undo is not None
        # A write that changes the key undoes onto the key it changed.
        assert undo.target_id == repo._row_target_id(
            event.before_value or event.after_value or {}
        )
        assert _table(repo) == old
        assert repo.undo_event(undo, actor="cli") is not None
        assert _table(repo) == new


def _audit_count(db: Database) -> int:
    row = db.execute("SELECT COUNT(*) FROM app.audit_log").fetchone()
    assert row is not None
    return int(row[0])
