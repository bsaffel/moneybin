"""Doctor invariants for app.* integrity (Invariant 10).

Covers the reusable audit-coverage check and the user_categories text-uniqueness
check added with the repository layer. Uses the function-scoped ``db`` fixture
(real encrypted DuckDB with the app schema initialized).
"""

# This module drives the doctor's per-table integrity helpers
# (_run_app_audit_coverage, _run_user_categories_uniqueness) directly —
# protected-member access is intentional.
# pyright: reportPrivateUsage=false
from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from typing import Any

import duckdb
import pytest
from pytest_mock import MockerFixture

from moneybin.database import Database
from moneybin.extractors.account_identity import UNNAMED_ACCOUNT_LABEL
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.repositories.balance_assertions_repo import BalanceAssertionsRepo
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.repositories.categorization_rules_repo import CategorizationRulesRepo
from moneybin.repositories.imports_repo import ImportsRepo
from moneybin.repositories.lot_selections_repo import LotSelectionsRepo
from moneybin.repositories.match_decisions_repo import MatchDecisionsRepo
from moneybin.repositories.pdf_formats_repo import PdfFormatsRepo
from moneybin.repositories.proposed_rules_repo import ProposedRulesRepo
from moneybin.repositories.securities_repo import SecuritiesRepo
from moneybin.repositories.security_price_repo import SecurityPriceRepo
from moneybin.repositories.tabular_formats_repo import TabularFormatsRepo
from moneybin.repositories.transaction_categories_repo import (
    TransactionCategoriesRepo,
)
from moneybin.repositories.transaction_splits_repo import TransactionSplitsRepo
from moneybin.repositories.user_categories_repo import UserCategoriesRepo
from moneybin.repositories.user_merchants_repo import UserMerchantsRepo
from moneybin.services.account_service import CLEAR, AccountService
from moneybin.services.doctor_service import (
    _BALANCE_ASSERTIONS_PK_EXPR,
    _SECURITY_PRICE_OVERRIDES_PK_EXPR,
    DoctorReport,
    DoctorService,
)
from moneybin.tables import (
    ACCOUNT_LINKS,
    ACCOUNT_SETTINGS,
    BALANCE_ASSERTIONS,
    BUDGETS,
    CATEGORIZATION_RULES,
    IMPORTS,
    LOT_SELECTIONS,
    MATCH_DECISIONS,
    PDF_FORMATS,
    PROPOSED_RULES,
    SECURITIES,
    SECURITY_PRICE_OVERRIDES,
    TABULAR_FORMATS,
    TRANSACTION_CATEGORIES,
    USER_CATEGORIES,
    USER_MERCHANTS,
)
from tests.moneybin.db_helpers import create_core_dim_stub_views, create_core_tables


def _insert_rule(repo: CategorizationRulesRepo) -> str:
    event = repo.insert(
        name="r",
        merchant_pattern="P",
        match_type="contains",
        min_amount=None,
        max_amount=None,
        account_id=None,
        category="Dining",
        subcategory=None,
        category_id=None,
        priority=100,
        created_by="user",
        actor="cli",
    )
    assert event.target_id is not None
    return event.target_id


def _insert_proposal(repo: ProposedRulesRepo, *, status: str = "tracking") -> str:
    event = repo.insert(
        merchant_pattern="P",
        match_type="contains",
        category="Dining",
        subcategory=None,
        category_id=None,
        status=status,
        sample_txn_ids=["t1"],
        actor="system",
    )
    assert event.target_id is not None
    return event.target_id


def _insert_merchant(repo: UserMerchantsRepo, *, name: str) -> str:
    event = repo.insert(
        raw_pattern=None,
        match_type="oneOf",
        canonical_name=name,
        category=None,
        subcategory=None,
        category_id=None,
        created_by="ai",
        exemplars=[],
        actor="system",
    )
    assert event.target_id is not None
    return event.target_id


def _bypass_insert(
    db: Database,
    *,
    category_id: str,
    category: str,
    subcategory: str | None = None,
    days_ago: int = 0,
) -> None:
    """Insert a user_categories row WITHOUT an audit row (simulated bypass)."""
    db.execute(
        "INSERT INTO app.user_categories "  # test input, not executing user SQL
        "(category_id, category, subcategory, is_active, created_at, updated_at) "
        "VALUES (?, ?, ?, true, now()::TIMESTAMP - (? * INTERVAL 1 DAY), "
        "now()::TIMESTAMP - (? * INTERVAL 1 DAY))",
        [category_id, category, subcategory, days_ago, days_ago],
    )


def test_audit_coverage_flags_bypass_row(db: Database) -> None:
    _bypass_insert(db, category_id="bypass1", category="Sneaky")
    result = DoctorService(db)._run_app_audit_coverage(USER_CATEGORIES, "category_id")
    assert result.status == "fail"
    assert "bypass1" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_row(db: Database) -> None:
    UserCategoriesRepo(db).insert(category="Proper", actor="user")
    result = DoctorService(db)._run_app_audit_coverage(USER_CATEGORIES, "category_id")
    assert result.status == "pass"
    assert result.affected_ids == []


def test_audit_coverage_flags_account_links_bypass(db: Database) -> None:
    """The GREATEST(decided_at, reversed_at) watermark catches a raw account_links write."""
    db.execute(
        "INSERT INTO app.account_links "  # test input, not executing user SQL
        "(link_id, account_id, ref_kind, ref_value, source_type, source_origin, "
        "status, decided_by, decided_at) VALUES "
        "('bypasslink', 'acct1', 'source_native', 'checking', 'ofx', 'wf', "
        "'accepted', 'auto', now()::TIMESTAMP)",
    )
    result = DoctorService(db)._run_app_audit_coverage(
        ACCOUNT_LINKS, "link_id", updated_expr="GREATEST(decided_at, reversed_at)"
    )
    assert result.status == "fail"
    assert "bypasslink" in result.affected_ids


def test_audit_coverage_ignores_rows_outside_lookback(db: Database) -> None:
    # A bypass row last touched 30 days ago is outside the default 7-day window.
    _bypass_insert(db, category_id="old1", category="Ancient", days_ago=30)
    result = DoctorService(db)._run_app_audit_coverage(USER_CATEGORIES, "category_id")
    assert result.status == "pass"


def test_audit_coverage_full_scans_all(db: Database) -> None:
    # full=True bypasses the lookback window so even old bypass rows are caught.
    _bypass_insert(db, category_id="old2", category="Ancient", days_ago=30)
    result = DoctorService(db)._run_app_audit_coverage(
        USER_CATEGORIES, "category_id", full=True
    )
    assert result.status == "fail"
    assert "old2" in result.affected_ids


def test_audit_coverage_flags_audited_then_bypassed(db: Database) -> None:
    # A row audited at insert, then mutated by a raw bypass that advances
    # updated_at past the audit, must still be flagged — "some audit exists"
    # is not enough; the audit must cover the latest mutation.
    cid = UserCategoriesRepo(db).insert(category="WasAudited", actor="user").target_id
    assert cid is not None
    db.execute(
        "UPDATE app.user_categories "  # test input, not executing user SQL
        "SET updated_at = now()::TIMESTAMP + INTERVAL 1 DAY WHERE category_id = ?",
        [cid],
    )
    result = DoctorService(db)._run_app_audit_coverage(USER_CATEGORIES, "category_id")
    assert result.status == "fail"
    assert cid in result.affected_ids


def test_user_categories_uniqueness_flags_duplicate(db: Database) -> None:
    _bypass_insert(db, category_id="dup1", category="Dining", subcategory="Coffee")
    _bypass_insert(db, category_id="dup2", category="Dining", subcategory="Coffee")
    result = DoctorService(db)._run_user_categories_uniqueness()
    assert result.status == "fail"
    assert "Dining" in (result.detail or "")


def test_user_categories_uniqueness_passes_when_distinct(db: Database) -> None:
    repo = UserCategoriesRepo(db)
    repo.insert(category="Dining", subcategory="Coffee", actor="user")
    repo.insert(category="Dining", subcategory="Lunch", actor="user")
    result = DoctorService(db)._run_user_categories_uniqueness()
    assert result.status == "pass"


# ---------------------------------------------------------------------------
# user_merchants: audit coverage + orphan warning
# ---------------------------------------------------------------------------


def test_audit_coverage_passes_for_repo_mutated_merchant(db: Database) -> None:
    _insert_merchant(UserMerchantsRepo(db), name="Amazon")
    result = DoctorService(db)._run_app_audit_coverage(USER_MERCHANTS, "merchant_id")
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_merchant(db: Database) -> None:
    db.execute(
        "INSERT INTO app.user_merchants "  # test input, not executing user SQL
        "(merchant_id, match_type, canonical_name, created_by, updated_at) "
        "VALUES ('bypassM', 'oneOf', 'Sneaky', 'ai', now()::TIMESTAMP)"
    )
    result = DoctorService(db)._run_app_audit_coverage(USER_MERCHANTS, "merchant_id")
    assert result.status == "fail"
    assert "bypassM" in result.affected_ids


def test_user_merchants_orphan_warns_for_unreferenced_merchant(db: Database) -> None:
    # A merchant no categorization references, last touched outside the lookback
    # window, warns (never fails — deletion-by-design leaves merchants behind).
    mid = _insert_merchant(UserMerchantsRepo(db), name="Stale Co")
    db.execute(
        "UPDATE app.user_merchants "  # test input, not executing user SQL
        "SET updated_at = now()::TIMESTAMP - INTERVAL 30 DAY WHERE merchant_id = ?",
        [mid],
    )
    result = DoctorService(db)._run_user_merchants_orphans()
    assert result.status == "warn"
    assert mid in result.affected_ids


def test_user_merchants_orphan_passes_for_recent_merchant(db: Database) -> None:
    # A freshly-created merchant (within the lookback window) is not flagged,
    # even with no referencing categorization yet.
    _insert_merchant(UserMerchantsRepo(db), name="Fresh Co")
    result = DoctorService(db)._run_user_merchants_orphans()
    assert result.status == "pass"


# ---------------------------------------------------------------------------
# categorization_rules + proposed_rules: coverage (proposed_rules uses
# proposed_at as the watermark — no updated_at column) + proposal->rule FK
# ---------------------------------------------------------------------------


def test_audit_coverage_passes_for_repo_mutated_rule(db: Database) -> None:
    _insert_rule(CategorizationRulesRepo(db))
    result = DoctorService(db)._run_app_audit_coverage(CATEGORIZATION_RULES, "rule_id")
    assert result.status == "pass"


def test_audit_coverage_passes_for_repo_mutated_proposal(db: Database) -> None:
    _insert_proposal(ProposedRulesRepo(db))
    result = DoctorService(db)._run_app_audit_coverage(
        PROPOSED_RULES, "proposed_rule_id", updated_col="proposed_at"
    )
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_proposal(db: Database) -> None:
    db.execute(
        "INSERT INTO app.proposed_rules "  # test input, not executing user SQL
        "(proposed_rule_id, merchant_pattern, category, status, proposed_at) "
        "VALUES ('bypassP', 'P', 'Dining', 'tracking', now()::TIMESTAMP)"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        PROPOSED_RULES, "proposed_rule_id", updated_col="proposed_at"
    )
    assert result.status == "fail"
    assert "bypassP" in result.affected_ids


def test_proposed_rules_rule_fk_flags_dangling_reference(db: Database) -> None:
    repo = ProposedRulesRepo(db)
    pid = _insert_proposal(repo, status="pending")
    repo.mark_approved(pid, rule_id="ghostrule", actor="cli")  # no such rule
    result = DoctorService(db)._run_proposed_rules_rule_fk()
    assert result.status == "fail"
    assert pid in result.affected_ids


def test_proposed_rules_rule_fk_passes_for_resolved_and_null(db: Database) -> None:
    rule_id = _insert_rule(CategorizationRulesRepo(db))
    proposals = ProposedRulesRepo(db)
    approved = _insert_proposal(proposals, status="pending")
    proposals.mark_approved(approved, rule_id=rule_id, actor="cli")  # resolves
    _insert_proposal(proposals)  # rule_id stays NULL — not an FK violation
    result = DoctorService(db)._run_proposed_rules_rule_fk()
    assert result.status == "pass"


@pytest.mark.parametrize(
    ("raised", "status"),
    [
        (
            duckdb.CatalogException("Table with name proposed_rules does not exist"),
            "skipped",
        ),
        (duckdb.BinderException("column hunter2-secret-value not found"), "warn"),
        (duckdb.IOException("could not read hunter2-secret-value"), "warn"),
    ],
)
def test_proposed_rules_rule_fk_skips_only_missing_relation(
    db: Database,
    mocker: MockerFixture,
    raised: Exception,
    status: str,
) -> None:
    mocker.patch.object(db, "execute", side_effect=raised)
    result = DoctorService(db)._run_proposed_rules_rule_fk()
    assert result.status == status
    assert "hunter2-secret-value" not in (result.detail or "")
    if status == "warn":
        assert type(raised).__name__ in (result.detail or "")
        assert "moneybin refresh" in (result.detail or "")


def test_query_failed_routing_on_real_duckdb_errors(db: Database) -> None:
    """A real missing column warns (refresh first); a real missing table skips.

    The missing-column shape is what an upgraded-but-unrefreshed profile looks
    like, so it must not count as a failure that exits doctor non-zero.
    """
    db.execute(f"DROP TABLE {PROPOSED_RULES.full_name}")
    db.execute(  # test fixture DDL, not user SQL
        f"CREATE TABLE {PROPOSED_RULES.full_name} (proposed_rule_id VARCHAR)"
    )
    with pytest.raises(duckdb.BinderException) as raised:
        db.execute(f"SELECT rule_id FROM {PROPOSED_RULES.full_name}")  # noqa: S608  # TableRef constant in test input, not user SQL
    engine_message = str(raised.value)

    warned = DoctorService(db)._run_proposed_rules_rule_fk()
    assert warned.status == "warn"
    detail = warned.detail or ""
    assert "BinderException" in detail
    assert "moneybin refresh" in detail
    assert "persists after a refresh" in detail
    assert engine_message not in detail
    assert "Referenced column" not in detail
    report = DoctorReport(invariants=[warned], transaction_count=0)
    assert (report.failing, report.warning) == (0, 1)

    db.execute(f"DROP TABLE {CATEGORIZATION_RULES.full_name}")
    skipped = DoctorService(db)._run_proposed_rules_rule_fk()
    assert skipped.status == "skipped"
    assert skipped.detail == "FK check unavailable"


# ---------------------------------------------------------------------------
# transaction_categories: coverage (keys on categorized_at) + transaction FK
# ---------------------------------------------------------------------------


def test_audit_coverage_passes_for_repo_mutated_categorization(db: Database) -> None:
    TransactionCategoriesRepo(db).set(
        "tcov",
        category="Dining",
        subcategory=None,
        category_id=None,
        categorized_by="user",
        actor="cli",
    )
    result = DoctorService(db)._run_app_audit_coverage(
        TRANSACTION_CATEGORIES, "transaction_id", updated_col="categorized_at"
    )
    assert result.status == "pass"


def test_transaction_categories_fk_flags_orphan(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.fct_transactions "  # test input, not executing user SQL
        "(transaction_id, account_id, transaction_date, amount, source_type) "
        "VALUES ('t_ok', 'a1', DATE '2026-01-01', -5.00, 'csv')"
    )
    repo = TransactionCategoriesRepo(db)
    repo.set(
        "t_ok",
        category="Dining",
        subcategory=None,
        category_id=None,
        categorized_by="user",
        actor="cli",
    )
    repo.set(
        "t_orphan",  # no fct_transactions row
        category="Dining",
        subcategory=None,
        category_id=None,
        categorized_by="user",
        actor="cli",
    )
    result = DoctorService(db)._run_transaction_categories_fk()
    assert result.status == "fail"
    assert result.affected_ids == ["t_orphan"]


def test_transaction_categories_fk_passes_when_all_resolve(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.fct_transactions "  # test input, not executing user SQL
        "(transaction_id, account_id, transaction_date, amount, source_type) "
        "VALUES ('t_ok', 'a1', DATE '2026-01-01', -5.00, 'csv')"
    )
    TransactionCategoriesRepo(db).set(
        "t_ok",
        category="Dining",
        subcategory=None,
        category_id=None,
        categorized_by="user",
        actor="cli",
    )
    result = DoctorService(db)._run_transaction_categories_fk()
    assert result.status == "pass"


def _insert_split(repo: TransactionSplitsRepo, *, split_id: str, txn: str) -> None:
    repo.insert(
        split_id=split_id,
        transaction_id=txn,
        amount=Decimal("-5.00"),
        category="Dining",
        subcategory=None,
        category_id=None,
        note=None,
        ord=0,
        actor="cli",
    )


def test_transaction_splits_fk_flags_orphan(db: Database) -> None:
    """A split left on a re-keyed id would otherwise be invisible.

    ``repoint_transaction`` deliberately leaves an allocation where it is when
    the surviving transaction is already split, so this is the only surface
    that reports it.
    """
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.fct_transactions "  # test input, not executing user SQL
        "(transaction_id, account_id, transaction_date, amount, source_type) "
        "VALUES ('t_ok', 'a1', DATE '2026-01-01', -5.00, 'csv')"
    )
    repo = TransactionSplitsRepo(db)
    _insert_split(repo, split_id="s_ok00000001", txn="t_ok")
    _insert_split(repo, split_id="s_orphan0001", txn="t_orphan")

    result = DoctorService(db)._run_transaction_splits_fk()

    assert result.status == "fail"
    assert result.affected_ids == ["s_orphan0001"]


def test_transaction_splits_fk_passes_when_all_resolve(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.fct_transactions "  # test input, not executing user SQL
        "(transaction_id, account_id, transaction_date, amount, source_type) "
        "VALUES ('t_ok', 'a1', DATE '2026-01-01', -5.00, 'csv')"
    )
    _insert_split(TransactionSplitsRepo(db), split_id="s_ok00000001", txn="t_ok")

    result = DoctorService(db)._run_transaction_splits_fk()

    assert result.status == "pass"


def _insert_match(
    repo: MatchDecisionsRepo,
    *,
    match_id: str,
    account_id: str = "a1",
    account_id_b: str | None = None,
) -> None:
    repo.insert(
        match_id=match_id,
        source_transaction_id_a="sa",
        source_type_a="csv",
        source_origin_a="bank",
        source_transaction_id_b="sb",
        source_type_b="ofx",
        source_origin_b="bank",
        account_id=account_id,
        confidence_score=0.95,
        match_signals={},
        match_tier="3",
        match_status="accepted",
        decided_by="auto",
        account_id_b=account_id_b,
        actor="system",
    )


def test_audit_coverage_passes_for_repo_mutated_tabular_format(db: Database) -> None:
    TabularFormatsRepo(db).set(
        name="chase_credit",
        institution_name="Chase",
        file_type="csv",
        delimiter=",",
        encoding="utf-8",
        skip_rows=0,
        sheet=None,
        header_signature=["Date", "Amount"],
        field_mapping={"date": "Date"},
        sign_convention="negative_is_expense",
        date_format="%m/%d/%Y",
        number_format="us",
        skip_trailing_patterns=None,
        multi_account=False,
        source="detected",
        times_used=0,
        last_used_at=None,
        actor="system",
    )
    result = DoctorService(db)._run_app_audit_coverage(TABULAR_FORMATS, "name")
    assert result.status == "pass"


_MATCH_DECISIONS_WATERMARK = "GREATEST(decided_at, reversed_at)"


def test_audit_coverage_passes_for_repo_mutated_match_decision(db: Database) -> None:
    _insert_match(MatchDecisionsRepo(db), match_id="m1")
    result = DoctorService(db)._run_app_audit_coverage(
        MATCH_DECISIONS, "match_id", updated_expr=_MATCH_DECISIONS_WATERMARK
    )
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_reverse_match_decision(db: Database) -> None:
    # Insert via the repo (audited), then a RAW reverse that bumps reversed_at
    # without an audit row. The GREATEST(decided_at, reversed_at) watermark
    # advances past the insert's audit, so the bypass reversal must be flagged —
    # a plain decided_at watermark would miss it.
    _insert_match(MatchDecisionsRepo(db), match_id="mrev")
    db.execute(
        "UPDATE app.match_decisions "  # test input, not executing user SQL
        "SET reversed_at = now()::TIMESTAMP, reversed_by = 'user', "
        "match_status = 'reversed' WHERE match_id = 'mrev'"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        MATCH_DECISIONS, "match_id", updated_expr=_MATCH_DECISIONS_WATERMARK
    )
    assert result.status == "fail"
    assert "mrev" in result.affected_ids


def test_audit_coverage_flags_bypass_decided_at_after_reverse(db: Database) -> None:
    # The case COALESCE(reversed_at, decided_at) would miss: a reversed row whose
    # decided_at is then bumped by a RAW update (no audit). GREATEST tracks the
    # later of the two columns, so the post-reversal bump is still flagged.
    repo = MatchDecisionsRepo(db)
    _insert_match(repo, match_id="mpost")
    repo.reverse("mpost", reversed_by="user", actor="cli")  # audited reverse
    db.execute(
        "UPDATE app.match_decisions "  # test input, not executing user SQL
        "SET decided_at = now()::TIMESTAMP + INTERVAL 1 HOUR WHERE match_id = 'mpost'"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        MATCH_DECISIONS, "match_id", updated_expr=_MATCH_DECISIONS_WATERMARK
    )
    assert result.status == "fail"
    assert "mpost" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_import(db: Database) -> None:
    ImportsRepo(db).set("imp1", labels=["budget-2026"], actor="cli")
    result = DoctorService(db)._run_app_audit_coverage(IMPORTS, "import_id")
    assert result.status == "pass"


def test_audit_coverage_rejects_non_allowlisted_updated_expr(db: Database) -> None:
    # Defense-in-depth: a watermark expression outside the allowlist is refused
    # before it can be spliced into SQL (security.md: allowlist dynamic SQL).
    with pytest.raises(ValueError, match="updated_expr not in allowlist"):
        DoctorService(db)._run_app_audit_coverage(
            MATCH_DECISIONS, "match_id", updated_expr="decided_at); DROP TABLE x --"
        )


def test_audit_coverage_rejects_non_allowlisted_pk_expr(db: Database) -> None:
    with pytest.raises(ValueError, match="pk_expr not in allowlist"):
        DoctorService(db)._run_app_audit_coverage(
            BALANCE_ASSERTIONS, "account_id", pk_expr="account_id); DROP TABLE x --"
        )


def test_match_decisions_account_fk_flags_orphan(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts (account_id) VALUES ('a1')"  # test input
    )
    repo = MatchDecisionsRepo(db)
    _insert_match(repo, match_id="m_ok", account_id="a1")
    _insert_match(repo, match_id="m_orphan", account_id="a_missing")
    result = DoctorService(db)._run_match_decisions_account_fk()
    assert result.status == "fail"
    assert result.affected_ids == ["m_orphan"]


def test_match_decisions_account_fk_flags_orphan_counterparty(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts (account_id) VALUES ('a1')"  # test input
    )
    repo = MatchDecisionsRepo(db)
    # account_id resolves, but the transfer counterparty account_id_b does not.
    _insert_match(repo, match_id="m_xfer", account_id="a1", account_id_b="a_missing")
    result = DoctorService(db)._run_match_decisions_account_fk()
    assert result.status == "fail"
    assert result.affected_ids == ["m_xfer"]


def test_match_decisions_account_fk_passes_when_all_resolve(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts (account_id) VALUES ('a1'), ('a2')"  # test input
    )
    repo = MatchDecisionsRepo(db)
    _insert_match(repo, match_id="m1", account_id="a1")
    _insert_match(repo, match_id="m2", account_id="a1", account_id_b="a2")
    result = DoctorService(db)._run_match_decisions_account_fk()
    assert result.status == "pass"


def test_run_all_includes_app_integrity_invariants(db: Database) -> None:
    report = DoctorService(db).run_all()
    names = {r.name for r in report.invariants}
    assert "app_audit_coverage_user_categories" in names
    assert "app_user_categories_uniqueness" in names
    assert "app_audit_coverage_user_merchants" in names
    assert "app_user_merchants_orphans" in names
    assert "app_audit_coverage_categorization_rules" in names
    assert "app_audit_coverage_proposed_rules" in names
    assert "app_proposed_rules_rule_fk" in names
    assert "app_audit_coverage_transaction_categories" in names
    assert "app_transaction_categories_fk" in names
    assert "app_transaction_splits_fk" in names
    assert "app_audit_coverage_account_settings" in names
    assert "app_audit_coverage_balance_assertions" in names
    assert "app_audit_coverage_budgets" in names
    assert "app_audit_coverage_tabular_formats" in names
    assert "app_audit_coverage_match_decisions" in names
    assert "app_audit_coverage_imports" in names
    assert "app_account_settings_account_fk" in names
    assert "app_account_settings_reserved_display_name" in names
    assert "app_balance_assertions_account_fk" in names
    assert "app_budgets_category_fk" in names
    assert "app_match_decisions_account_fk" in names
    assert "app_audit_coverage_pdf_formats" in names
    assert "app_pdf_formats_recipe_validity" in names
    assert "app_pdf_formats_bounds" in names
    assert "app_pdf_formats_fingerprint_shape" in names
    assert "app_audit_coverage_securities" in names
    assert "app_audit_coverage_lot_selections" in names


# ---------------------------------------------------------------------------
# Batch C: account_settings / balance_assertions / budgets (Invariant 10 PRs 6/9/10)
# ---------------------------------------------------------------------------


def _seed_source_account(
    db: Database,
    account_id: str,
    *,
    account_label: str | None,
    source: str = "tabular",
    extracted_at: str = "2026-01-01 00:00:00",
    account_number: str | None = None,
    account_number_masked: str | None = None,
    mask: str | None = None,
    source_account_key: str | None = None,
) -> None:
    """Stand in for the ``prep.stg_*__accounts`` view the transform builds.

    Beyond ``account_id``/``account_label``/``extracted_at``, also carries the
    columns ``dim_accounts.sql`` derives a last four from for each source:
    ``account_number``/``account_number_masked`` on tabular
    (``stg_tabular__accounts.sql``), ``mask`` on plaid
    (``stg_plaid__accounts.sql``), ``source_account_key`` on ofx
    (``stg_ofx__accounts.sql``). The reserved-label check must read the same
    columns to know whether a last four is derivable for a row before deciding
    whether the model would actually promote the folded label bare.

    OFX has no ``account_label`` column at all (mirrored from
    ``dim_accounts.sql``'s ``ofx_accounts`` CTE, which casts
    ``NULL::TEXT AS account_label``), so ``account_label`` must be ``None``
    for ``source="ofx"``.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.stg_tabular__accounts "
        "(account_id TEXT, account_label TEXT, extracted_at TIMESTAMP, "
        "account_number TEXT, account_number_masked TEXT)"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.stg_plaid__accounts "
        "(account_id TEXT, account_label TEXT, extracted_at TIMESTAMP, mask TEXT)"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.stg_ofx__accounts "
        "(account_id TEXT, extracted_at TIMESTAMP, source_account_key TEXT)"
    )
    if source == "tabular":
        db.execute(
            "INSERT INTO prep.stg_tabular__accounts "
            "(account_id, account_label, extracted_at, account_number, "
            "account_number_masked) VALUES (?, ?, ?, ?, ?)",
            [
                account_id,
                account_label,
                extracted_at,
                account_number,
                account_number_masked,
            ],
        )
    elif source == "plaid":
        db.execute(
            "INSERT INTO prep.stg_plaid__accounts "
            "(account_id, account_label, extracted_at, mask) VALUES (?, ?, ?, ?)",
            [account_id, account_label, extracted_at, mask],
        )
    elif source == "ofx":
        if account_label is not None:
            raise ValueError("ofx has no account_label column; pass None")
        db.execute(
            "INSERT INTO prep.stg_ofx__accounts "
            "(account_id, extracted_at, source_account_key) VALUES (?, ?, ?)",
            [account_id, extracted_at, source_account_key],
        )
    else:
        raise ValueError(f"unsupported source: {source!r}")


def _upsert_settings(
    repo: AccountSettingsRepo, account_id: str, display_name: str = "Checking"
) -> None:
    repo.set(
        account_id=account_id,
        display_name=display_name,
        official_name=None,
        last_four="1234",
        account_subtype="checking",
        holder_category="personal",
        currency_code="USD",
        credit_limit=None,
        archived=False,
        archived_at=None,
        include_in_net_worth=True,
        default_cost_basis_method=None,
        investment_source_type=None,
        investment_source_type_changed_at=None,
        archived_changed_at=None,
        currency_code_changed_at=None,
        default_cost_basis_method_changed_at=None,
        actor="cli",
    )


def test_audit_coverage_passes_for_repo_mutated_account_settings(db: Database) -> None:
    _upsert_settings(AccountSettingsRepo(db), "acct_cov")
    result = DoctorService(db)._run_app_audit_coverage(ACCOUNT_SETTINGS, "account_id")
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_account_settings(db: Database) -> None:
    db.execute(
        "INSERT INTO app.account_settings (account_id, display_name) "  # test input, not executing user SQL
        "VALUES ('bypassA', 'Sneaky')"
    )
    result = DoctorService(db)._run_app_audit_coverage(ACCOUNT_SETTINGS, "account_id")
    assert result.status == "fail"
    assert "bypassA" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_balance_assertion(db: Database) -> None:
    BalanceAssertionsRepo(db).set(
        "acct_cov", date(2026, 5, 1), balance=Decimal("10.00"), notes=None, actor="cli"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        BALANCE_ASSERTIONS, "account_id", pk_expr=_BALANCE_ASSERTIONS_PK_EXPR
    )
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_balance_assertion(db: Database) -> None:
    # Raw insert, no audit — the composite pk_expr must reconstruct the same
    # target_id the repo would emit ("account_id|YYYY-MM-DD") to flag it.
    db.execute(
        "INSERT INTO app.balance_assertions (account_id, assertion_date, balance) "  # test input, not executing user SQL
        "VALUES ('bypassB', DATE '2026-05-01', 5.00)"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        BALANCE_ASSERTIONS, "account_id", pk_expr=_BALANCE_ASSERTIONS_PK_EXPR
    )
    assert result.status == "fail"
    assert "bypassB|2026-05-01" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_budget(db: Database) -> None:
    BudgetsRepo(db).insert(
        category="Dining",
        category_id=None,
        monthly_amount=Decimal("200.00"),
        start_month="2026-05",
        actor="cli",
    )
    result = DoctorService(db)._run_app_audit_coverage(BUDGETS, "budget_id")
    assert result.status == "pass"


def test_audit_coverage_passes_for_repo_mutated_security(db: Database) -> None:
    SecuritiesRepo(db).upsert(
        security_id=None, name="Apple Inc.", security_type="equity", actor="cli"
    )
    result = DoctorService(db)._run_app_audit_coverage(SECURITIES, "security_id")
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_security(db: Database) -> None:
    db.execute(
        "INSERT INTO app.securities (security_id, name, security_type) "  # test input, not executing user SQL
        "VALUES ('bypass_sec', 'Sneaky Corp', 'equity')"
    )
    result = DoctorService(db)._run_app_audit_coverage(SECURITIES, "security_id")
    assert result.status == "fail"
    assert "bypass_sec" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_lot_selection(db: Database) -> None:
    # lot_selections.set audits the whole disposal as ONE row (collection-shaped
    # before/after), not one audit row per (investment_transaction_id, lot_id) —
    # the coverage check keys on investment_transaction_id alone to match.
    LotSelectionsRepo(db).set_for_disposal(
        investment_transaction_id="sell_cov",
        selections=[("lot_a", Decimal("2"))],
        actor="cli",
    )
    result = DoctorService(db)._run_app_audit_coverage(
        LOT_SELECTIONS, "investment_transaction_id", updated_col="created_at"
    )
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_lot_selection(db: Database) -> None:
    db.execute(
        "INSERT INTO app.lot_selections "  # test input, not executing user SQL
        "(investment_transaction_id, lot_id, quantity) "
        "VALUES ('bypass_sell', 'lot_x', 3)"
    )
    result = DoctorService(db)._run_app_audit_coverage(
        LOT_SELECTIONS, "investment_transaction_id", updated_col="created_at"
    )
    assert result.status == "fail"
    assert "bypass_sell" in result.affected_ids


def test_account_settings_account_fk_flags_orphan(db: Database) -> None:
    create_core_tables(db)  # dim_accounts exists but empty
    _upsert_settings(AccountSettingsRepo(db), "ghost_acct")
    result = DoctorService(db)._run_account_settings_account_fk()
    assert result.status == "fail"
    assert result.affected_ids == ["ghost_acct"]


def test_account_settings_account_fk_passes_when_resolved(db: Database) -> None:
    create_core_tables(db)
    db.execute(
        "INSERT INTO core.dim_accounts "  # test input, not executing user SQL
        "(account_id, account_type, institution_name, source_type) "
        "VALUES ('real_acct', 'CHECKING', 'Bank', 'ofx')"
    )
    _upsert_settings(AccountSettingsRepo(db), "real_acct")
    result = DoctorService(db)._run_account_settings_account_fk()
    assert result.status == "pass"


@pytest.mark.parametrize(
    "stored",
    [
        UNNAMED_ACCOUNT_LABEL,
        "  unnamed  ACCOUNT ",
        "Ｕｎｎａｍｅｄ ａｃｃｏｕｎｔ",
    ],
    ids=["byte-exact", "padded-doubled-cased", "nfkc-fullwidth"],
)
def test_account_settings_reserved_display_name_flags_every_fold(
    db: Database, stored: str
) -> None:
    """Each fixture must isolate one limb of the fold the matcher applies.

    ``normalize_reference`` NFKC-normalizes, casefolds, and collapses
    whitespace. The whitespace/case fixture alone leaves a ``.lower().split()``
    spelling of the check green, and neither variant proves the byte-exact
    label is caught -- the case a re-imported export actually produces.
    """
    # Seeded through the repo, not a raw INSERT: `AccountSettingsRepo.set` is
    # the write this row came from, and it validates lengths and shapes but no
    # vocabulary, which is exactly why such a row can exist.
    _upsert_settings(AccountSettingsRepo(db), "acct_stale", display_name=stored)
    result = DoctorService(db)._run_account_settings_reserved_display_name()
    assert result.status == "fail"
    assert result.affected_ids == ["acct_stale"]
    assert UNNAMED_ACCOUNT_LABEL in (result.detail or "")


def test_account_settings_reserved_display_name_passes_for_a_real_name(
    db: Database,
) -> None:
    _upsert_settings(AccountSettingsRepo(db), "acct_named")
    result = DoctorService(db)._run_account_settings_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_flags_a_source_label(
    db: Database,
) -> None:
    """A source label folding onto the label reaches the dim with no app row.

    `dim_accounts.sql` filters its two account_label arms with a byte-exact
    `<> 'Unnamed account'`, so a sheet's Account column reading `unnamed
    account` is promoted as a human-authored name. Nothing is written to
    `app.*` on that path, so the sibling check above cannot see it.
    """
    _seed_source_account(db, "acct_src", account_label="unnamed account")
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "fail"
    assert result.affected_ids == ["acct_src"]
    assert UNNAMED_ACCOUNT_LABEL in (result.detail or "")


def test_dim_accounts_reserved_display_name_ignores_the_generated_terminal(
    db: Database,
) -> None:
    """The ladder's own terminal arm is the sentinel, not a defect.

    `dim_accounts.sql` filters both account_label arms with a byte-exact
    `<> 'Unnamed account'`, so a source label spelled that way is never
    promoted and the account falls through to the generated terminal.
    Reporting it would fail the check on every profile holding one bare
    import.
    """
    _seed_source_account(db, "acct_terminal", account_label=UNNAMED_ACCOUNT_LABEL)
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_leaves_the_override_to_its_sibling(
    db: Database,
) -> None:
    """One account, one report: an app override is the sibling check's finding.

    Both checks would otherwise name the same account with the same remedy,
    which reads as two defects. The source label folds too, so only the
    override's presence keeps this one quiet.
    """
    _seed_source_account(db, "acct_both", account_label="unnamed account")
    _upsert_settings(
        AccountSettingsRepo(db), "acct_both", display_name=UNNAMED_ACCOUNT_LABEL
    )
    assert DoctorService(db)._run_dim_accounts_reserved_display_name().status == "pass"
    settings_result = DoctorService(db)._run_account_settings_reserved_display_name()
    assert settings_result.affected_ids == ["acct_both"]


def test_dim_accounts_reserved_display_name_follows_the_dim_recency_merge(
    db: Database,
) -> None:
    """Only the label the dim will actually promote counts as the defect.

    `dim_accounts.sql` resolves account_label with `ARG_MAX(account_label,
    extracted_at)` across every contributing source, so a reserved spelling a
    later import already replaced never reaches `display_name`. A check that
    scanned all source rows instead would report an account whose name is
    already fine, and no rename could clear it.
    """
    _seed_source_account(
        db, "acct_renamed", account_label="unnamed account", extracted_at="2026-01-01"
    )
    _seed_source_account(
        db,
        "acct_renamed",
        account_label="Vacation Fund",
        source="plaid",
        extracted_at="2026-06-01",
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_passes_after_the_override_is_cleared(
    db: Database,
) -> None:
    """The prescribed remedy must not re-fail the check that prescribed it.

    `--clear-display-name` writes `app.account_settings` and nothing else, and
    `core.dim_accounts` is `kind FULL` — a materialized snapshot that keeps the
    reserved name and `display_name_is_user_set = TRUE` until the next refresh.
    Reading provenance off that snapshot while reading the override live reports
    the account the user just fixed as a source-authored collision, so `system
    doctor` stays red for doing exactly what it asked.
    """
    create_core_tables(db)
    _seed_source_account(db, "acct_cleared", account_label="Vacation Fund")
    db.execute(
        "INSERT INTO core.dim_accounts "  # test input, not executing user SQL
        "(account_id, display_name, display_name_is_user_set) "
        "VALUES ('acct_cleared', 'unnamed account', TRUE)"
    )
    # The legacy row the sibling check exists for: stored before either write
    # guard shipped, so it goes in through the repo, which validates shapes but
    # no vocabulary.
    _upsert_settings(
        AccountSettingsRepo(db), "acct_cleared", display_name="unnamed account"
    )
    AccountService(db).settings_update("acct_cleared", actor="cli", display_name=CLEAR)
    assert (
        DoctorService(db)._run_account_settings_reserved_display_name().status == "pass"
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_ignores_a_derivable_tabular_last_four(
    db: Database,
) -> None:
    """A folded label that would be suffixed with a last four is not a collision.

    `dim_accounts.sql`'s account_label arm only promotes the label bare when no
    last four can be derived; when one exists it renders `<label> …<four>`,
    which no longer folds onto the reserved label. Here `account_number`
    supplies a derivable last four, so this row must not be reported.
    """
    _seed_source_account(
        db,
        "acct_tabular_lastfour",
        account_label="unnamed account",
        account_number="1234567890",
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_ignores_a_derivable_plaid_last_four(
    db: Database,
) -> None:
    """Same false-positive fix, exercised through Plaid's `mask` column."""
    _seed_source_account(
        db,
        "acct_plaid_lastfour",
        account_label="unnamed account",
        source="plaid",
        mask="7890",
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_still_flags_with_no_last_four(
    db: Database,
) -> None:
    """The collision stays live when no last four is derivable for the row.

    Same folded label as the last-four fixtures above, but with no
    `account_number`/`account_number_masked` supplied, so `dim_accounts.sql`
    would actually promote the label bare and collide with the reserved name.
    """
    _seed_source_account(
        db,
        "acct_tabular_no_lastfour",
        account_label="unnamed account",
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "fail"
    assert result.affected_ids == ["acct_tabular_no_lastfour"]


def test_dim_accounts_reserved_display_name_ignores_a_derivable_ofx_last_four(
    db: Database,
) -> None:
    """A last four merged in from a linked OFX source still clears the row.

    ``dim_accounts.sql`` merges ``last_four_derived`` across all three
    ``ofx``/``tabular``/``plaid`` sources sharing one ``account_id`` -- the
    ordinary shape of an ``accounts links run`` merge -- and OFX has the
    highest source-rank priority (0). Here the tabular row supplies the folded
    label with no last four of its own, and the OFX row (linked to the same
    ``account_id``) supplies one via its ``source_account_key`` digits, so the
    model would render ``"<label> …<four>"`` and never actually collide with
    the reserved label. A check that only unions tabular/plaid would miss the
    OFX row's contribution and wrongly report this account.
    """
    _seed_source_account(
        db,
        "acct_ofx_merged",
        account_label="unnamed account",
        source="tabular",
    )
    _seed_source_account(
        db,
        "acct_ofx_merged",
        account_label=None,
        source="ofx",
        source_account_key="ofx1237890",
    )
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "pass"
    assert result.affected_ids == []


def test_dim_accounts_reserved_display_name_masks_an_unresolved_source_key(
    db: Database,
) -> None:
    """An unresolved account's `account_id` is its source-native key -- mask it.

    `account_id` here is `COALESCE(links.account_id, a.account_id)`
    (mirrored in `stg_tabular__accounts.sql` / `stg_plaid__accounts.sql`); with
    no accepted resolver link it is the source-native key verbatim. Per
    `.claude/rules/identifiers.md`, that field is masked unconditionally on
    every surface -- never conditioned on whether a particular value happens
    to look synthetic.
    """
    _seed_source_account(db, "acct_9876543210", account_label="unnamed account")
    result = DoctorService(db)._run_dim_accounts_reserved_display_name()
    assert result.status == "fail"
    assert result.affected_ids == ["acct_****3210"]
    assert "9876543210" not in json.dumps(result.affected_ids)


def test_balance_assertions_account_fk_flags_orphan(db: Database) -> None:
    create_core_tables(db)  # dim_accounts exists but empty
    BalanceAssertionsRepo(db).set(
        "ghost_acct", date(2026, 5, 1), balance=Decimal("9.00"), notes=None, actor="cli"
    )
    result = DoctorService(db)._run_balance_assertions_account_fk()
    assert result.status == "fail"
    assert result.affected_ids == ["ghost_acct"]


def test_budgets_category_fk_flags_dangling_reference(db: Database) -> None:
    create_core_dim_stub_views(db)  # core.dim_categories exists but empty
    BudgetsRepo(db).insert(
        category="Dining",
        category_id="ghostcat",
        monthly_amount=Decimal("100.00"),
        start_month="2026-05",
        actor="cli",
    )
    result = DoctorService(db)._run_budgets_category_fk()
    assert result.status == "fail"
    assert len(result.affected_ids) == 1


def test_budgets_category_fk_passes_for_resolved_and_null(db: Database) -> None:
    # dim_categories view carrying one known category_id; budgets reference it
    # or leave category_id NULL (orphaned legacy row) — neither is a violation.
    db.execute(
        "CREATE OR REPLACE VIEW core.dim_categories AS SELECT 'cat_known' AS category_id"
    )
    repo = BudgetsRepo(db)
    repo.insert(
        category="Dining",
        category_id="cat_known",
        monthly_amount=Decimal("100.00"),
        start_month="2026-05",
        actor="cli",
    )
    repo.insert(
        category="Orphan",
        category_id=None,  # NULL FK — not a violation
        monthly_amount=Decimal("50.00"),
        start_month="2026-05",
        actor="cli",
    )
    result = DoctorService(db)._run_budgets_category_fk()
    assert result.status == "pass"


# ---------------------------------------------------------------------------
# Batch D: pdf_formats (Invariant 10 PR 12 — Phase 2a follow-up)
# ---------------------------------------------------------------------------

_VALID_RECIPE: dict[str, Any] = {
    "row_region": {"start_anchor": "Date", "end_anchor": "Total:"},
    "row_split": r"\s{2,}",
    "fields": [
        {
            "name": "date",
            "pattern": r"\d{2}/\d{2}",
            "cast": "date",
            "date_format": "%m/%d",
        },
        {"name": "amount", "pattern": r"-?\d+\.\d{2}", "cast": "decimal"},
    ],
    "sign_convention": "negative_is_expense",
    "routing": "transactions",
}

_VALID_FINGERPRINT: dict[str, Any] = {
    "issuer": "chase",
    "headers": ["Date", "Description", "Amount"],
    "page_bucket": "2-3",
}


def _bypass_pdf_format(
    db: Database,
    *,
    name: str,
    extraction_recipe: dict[str, Any] | str = _VALID_RECIPE,
    layout_fingerprint: dict[str, Any] | str | None = None,
    version: int = 1,
    times_used: int = 1,
    last_used_at: str | None = None,
    created_offset_seconds: int = 0,
    days_ago: int = 0,
) -> None:
    """Insert an app.pdf_formats row WITHOUT an audit row (simulated bypass).

    ``extraction_recipe`` / ``layout_fingerprint`` accept dicts (JSON-encoded
    here) or pre-built JSON strings (lets tests inject malformed payloads).
    ``last_used_at`` is an ISO timestamp literal or ``None``.
    ``created_offset_seconds`` lets a test push ``last_used_at`` before
    ``created_at`` for the bounds check.
    """
    recipe_json = (
        extraction_recipe
        if isinstance(extraction_recipe, str)
        else json.dumps(extraction_recipe)
    )
    fp = layout_fingerprint if layout_fingerprint is not None else _VALID_FINGERPRINT
    fp_json = fp if isinstance(fp, str) else json.dumps(fp)
    last_used_sql = f"TIMESTAMP '{last_used_at}'" if last_used_at else "NULL"
    db.execute(
        f"INSERT INTO app.pdf_formats "  # noqa: S608  # test input, not executing user SQL
        f"(name, institution_name, document_kind, layout_fingerprint, front_end, "
        f" extraction_recipe, routing, number_format, source, version, times_used, "
        f" last_used_at, created_at, updated_at) "
        f"VALUES (?, ?, ?, ?::JSON, ?, ?::JSON, ?, ?, ?, ?, ?, "
        f" {last_used_sql}, "
        f" now()::TIMESTAMP - (? * INTERVAL 1 DAY) "
        f"   + ({created_offset_seconds} * INTERVAL 1 SECOND), "
        f" now()::TIMESTAMP - (? * INTERVAL 1 DAY))",
        [
            name,
            "Issuer",
            "checking_statement",
            fp_json,
            "text",
            recipe_json,
            "transactions",
            "us",
            "detected",
            version,
            times_used,
            days_ago,
            days_ago,
        ],
    )


def _save_pdf_format(repo: PdfFormatsRepo, *, name: str) -> None:
    repo.save_new(
        name,
        _VALID_RECIPE,
        fingerprint=_VALID_FINGERPRINT,
        institution_name="Chase",
        document_kind="checking_statement",
        front_end="text",
        routing="transactions",
        actor="cli",
    )


def test_audit_coverage_passes_for_repo_mutated_pdf_format(db: Database) -> None:
    _save_pdf_format(PdfFormatsRepo(db), name="chase_checking")
    result = DoctorService(db)._run_app_audit_coverage(PDF_FORMATS, "name")
    assert result.status == "pass"


def test_audit_coverage_flags_bypass_pdf_format(db: Database) -> None:
    _bypass_pdf_format(db, name="bypass_pdf")
    result = DoctorService(db)._run_app_audit_coverage(PDF_FORMATS, "name")
    assert result.status == "fail"
    assert "bypass_pdf" in result.affected_ids


def test_pdf_formats_recipe_validity_flags_corrupt_recipe(db: Database) -> None:
    # extraction_recipe that's missing every required Recipe field —
    # Recipe.model_validate(json.loads(...)) must reject it.
    _bypass_pdf_format(db, name="corrupt_recipe", extraction_recipe={"oops": True})
    result = DoctorService(db)._run_pdf_formats_recipe_validity()
    assert result.status == "fail"
    assert "corrupt_recipe" in result.affected_ids


def test_pdf_formats_recipe_validity_passes_for_valid_recipe(db: Database) -> None:
    _save_pdf_format(PdfFormatsRepo(db), name="valid_recipe")
    result = DoctorService(db)._run_pdf_formats_recipe_validity()
    assert result.status == "pass"


def test_pdf_formats_bounds_flags_zero_version(db: Database) -> None:
    _bypass_pdf_format(db, name="bad_version", version=0)
    result = DoctorService(db)._run_pdf_formats_bounds()
    assert result.status == "fail"
    assert "bad_version" in result.affected_ids


def test_pdf_formats_bounds_flags_negative_times_used(db: Database) -> None:
    _bypass_pdf_format(db, name="bad_count", times_used=-1)
    result = DoctorService(db)._run_pdf_formats_bounds()
    assert result.status == "fail"
    assert "bad_count" in result.affected_ids


def test_pdf_formats_bounds_flags_last_used_before_created(db: Database) -> None:
    # last_used_at literal in 2020 + created_at = now() → last_used_at < created_at.
    _bypass_pdf_format(db, name="time_reversed", last_used_at="2020-01-01 00:00:00")
    result = DoctorService(db)._run_pdf_formats_bounds()
    assert result.status == "fail"
    assert "time_reversed" in result.affected_ids


def test_pdf_formats_bounds_passes_for_repo_saved_row(db: Database) -> None:
    _save_pdf_format(PdfFormatsRepo(db), name="sane_bounds")
    result = DoctorService(db)._run_pdf_formats_bounds()
    assert result.status == "pass"


def test_pdf_formats_fingerprint_shape_flags_missing_page_bucket(
    db: Database,
) -> None:
    _bypass_pdf_format(
        db,
        name="no_bucket",
        layout_fingerprint={"issuer": "x", "headers": ["A"]},  # page_bucket missing
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "no_bucket" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_missing_issuer(db: Database) -> None:
    _bypass_pdf_format(
        db,
        name="no_issuer",
        layout_fingerprint={"headers": ["A"], "page_bucket": "1"},
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "no_issuer" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_non_array_headers(db: Database) -> None:
    _bypass_pdf_format(
        db,
        name="bad_headers",
        layout_fingerprint={
            "issuer": "x",
            "headers": "Date,Amount",  # string instead of array
            "page_bucket": "1",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_headers" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_non_string_issuer(db: Database) -> None:
    _bypass_pdf_format(
        db,
        name="bad_issuer",
        layout_fingerprint={
            "issuer": ["Chase"],  # array instead of string — can never match
            "headers": ["A"],
            "page_bucket": "1",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_issuer" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_non_string_page_bucket(
    db: Database,
) -> None:
    _bypass_pdf_format(
        db,
        name="bad_bucket",
        layout_fingerprint={
            "issuer": "x",
            "headers": ["A"],
            "page_bucket": 1,  # number instead of string — can never match
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_bucket" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_numeric_header_element(
    db: Database,
) -> None:
    _bypass_pdf_format(
        db,
        name="bad_hdr_int",
        layout_fingerprint={
            "issuer": "x",
            "headers": [1, "B"],  # numeric element — can never match list[str]
            "page_bucket": "1",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_hdr_int" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_null_header_element(
    db: Database,
) -> None:
    _bypass_pdf_format(
        db,
        name="bad_hdr_null",
        layout_fingerprint={
            "issuer": "x",
            "headers": [None],  # null element — can never match list[str]
            "page_bucket": "1",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_hdr_null" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_object_header_element(
    db: Database,
) -> None:
    _bypass_pdf_format(
        db,
        name="bad_hdr_obj",
        layout_fingerprint={
            "issuer": "x",
            "headers": [{"k": 1}],  # object element — can never match
            "page_bucket": "1",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_hdr_obj" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_extra_keys(db: Database) -> None:
    # canonical 3 keys + an extra key — get_by_fingerprint serializes the
    # match key with exactly 3 fields, so canonical JSON equality misses
    # this row even though every required field is well-formed.
    _bypass_pdf_format(
        db,
        name="extra_key",
        layout_fingerprint={
            "issuer": "x",
            "headers": ["A"],
            "page_bucket": "1",
            "extra": "junk",
        },
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "extra_key" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_non_canonical_serialization(
    db: Database,
) -> None:
    # Structurally valid (3 string keys, string headers) but keys are NOT in
    # serialize_fingerprint's sorted order, so the textual `layout_fingerprint
    # = ?::JSON` lookup the replay path uses can never match this row.
    _bypass_pdf_format(
        db,
        name="non_canonical",
        layout_fingerprint='{"page_bucket": "1", "issuer": "x", "headers": ["A"]}',
    )
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "non_canonical" in result.affected_ids


def test_pdf_formats_fingerprint_shape_flags_out_of_domain_page_bucket(
    db: Database,
) -> None:
    # Structurally valid and canonically serialized, but page_bucket is not one
    # of compute_fingerprint's buckets ({"1","2-3","4+"}), so no real import can
    # ever produce this fingerprint — it is dead in the table.
    canonical = json.dumps(
        {"issuer": "x", "headers": ["A"], "page_bucket": "0"}, sort_keys=True
    )
    _bypass_pdf_format(db, name="bad_bucket_value", layout_fingerprint=canonical)
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "fail"
    assert "bad_bucket_value" in result.affected_ids


def test_pdf_formats_fingerprint_shape_passes_for_canonical_bypass_row(
    db: Database,
) -> None:
    # Negative control: a bypass row whose fingerprint IS the canonical
    # serialization is shape-valid (audit-coverage flags the bypass, not the
    # fingerprint-shape check) — the round-trip check must not over-flag it.
    canonical = json.dumps(
        {"issuer": "x", "headers": ["A", "B"], "page_bucket": "1"}, sort_keys=True
    )
    _bypass_pdf_format(db, name="canonical_bypass", layout_fingerprint=canonical)
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "pass"


def test_pdf_formats_fingerprint_shape_passes_for_repo_saved_row(
    db: Database,
) -> None:
    _save_pdf_format(PdfFormatsRepo(db), name="good_fp")
    result = DoctorService(db)._run_pdf_formats_fingerprint_shape()
    assert result.status == "pass"


def _bypass_price_override(db: Database, *, security_id: str) -> None:
    """Insert a price mark WITHOUT an audit row (simulated bypass)."""
    db.execute(
        "INSERT INTO app.security_price_overrides "  # test input, not executing user SQL
        "(security_id, price_date, quote_currency, close, note) "
        "VALUES (?, DATE '2026-07-12', 'USD', 214.55, 'sneaky')",
        [security_id],
    )


def test_audit_coverage_flags_price_override_bypass(db: Database) -> None:
    """A raw write to the price-mark table must be caught by the composite pk_expr.

    ``app.security_price_overrides`` is protected under Invariant 10, and its
    three-column PK means coverage only works if the check projects the same
    composite ``target_id`` ``SecurityPriceRepo`` emits. Registering the table
    with the single-column fallback would silently never match.
    """
    _bypass_price_override(db, security_id="bypasssec001")
    result = DoctorService(db)._run_app_audit_coverage(
        SECURITY_PRICE_OVERRIDES,
        "security_id",
        pk_expr=_SECURITY_PRICE_OVERRIDES_PK_EXPR,
    )
    assert result.status == "fail"
    assert "bypasssec001|2026-07-12|USD" in result.affected_ids


def test_audit_coverage_passes_for_repo_mutated_price_override(db: Database) -> None:
    SecurityPriceRepo(db).set(
        "abc123def456",
        date(2026, 7, 12),
        "USD",
        close=Decimal("214.55"),
        note=None,
        actor="cli",
    )
    result = DoctorService(db)._run_app_audit_coverage(
        SECURITY_PRICE_OVERRIDES,
        "security_id",
        pk_expr=_SECURITY_PRICE_OVERRIDES_PK_EXPR,
    )
    assert result.status == "pass"
    assert result.affected_ids == []


def test_price_override_coverage_is_registered_in_the_app_integrity_sweep(
    db: Database,
) -> None:
    """The check must run as part of the sweep, not only when called directly.

    Registering the pk_expr in the allowlist without adding the call site would
    leave the table uncovered in every real ``doctor`` run while the two tests
    above still passed.
    """
    _bypass_price_override(db, security_id="sweepsec0001")
    names = {
        r.name
        for r in DoctorService(db)._run_app_integrity(full=True)
        if r.status == "fail"
    }
    assert "app_audit_coverage_security_price_overrides" in names


# Twelve repo-wrapped tables predate this guard and have no audit-coverage check
# (verified byte-identical on origin/main). The guard pins the gap by EQUALITY so
# the set can only shrink: a newly repo-ified table that forgets its coverage
# call fails here rather than joining the list silently. Removing an entry is the
# fix; adding one needs a reason.
_AUDIT_COVERAGE_GAPS = frozenset({
    "ai_consent_grants",
    "categorization_decisions",
    "category_source_map",
    "export_destinations",
    "manual_investment_transactions",
    "merchant_link_decisions",
    "merchant_links",
    "security_link_decisions",
    "security_links",
    "transaction_notes",
    "transaction_splits",
    "transaction_tags",
})


def test_every_repo_table_has_audit_coverage_or_a_named_exemption(
    db: Database,
) -> None:
    """Enumerate the live repo registry, not the coverage list's own membership.

    ``app.profile_settings`` reached review with a repo, a migration, and an MCP
    tool but no coverage call, because the only assertions were ``"...x" in
    names`` — a shape that fires when someone adds a table and never when someone
    forgets one.
    """
    from moneybin.repositories import concrete_repo_classes

    covered = {
        r.name.removeprefix("app_audit_coverage_")
        for r in DoctorService(db)._run_app_integrity(full=False)
        if r.name.startswith("app_audit_coverage_")
    }
    uncovered = {c.table_ref.name for c in concrete_repo_classes()} - covered
    assert uncovered == _AUDIT_COVERAGE_GAPS
