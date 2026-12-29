"""Tests for CategorizationService write methods extracted from MCP tools.

Covers create_rules, deactivate_rule, create_category, toggle_category, and
the validate_rule_items boundary helper. The MCP-tool tests in
test_categorization_tools.py exercise the wiring; these tests pin the
service-layer behavior independently.
"""

from __future__ import annotations

from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.repositories.categorization_rules_repo import CategorizationRulesRepo
from moneybin.repositories.category_source_map_repo import CategorySourceMapRepo
from moneybin.repositories.user_merchants_repo import UserMerchantsRepo
from moneybin.services.audit_service import AuditService
from moneybin.services.categorization import (
    CategorizationRuleInput,
    CategorizationService,
    CategoryStateTarget,
    MerchantStateTarget,
    RuleStateTarget,
    validate_rule_items,
)
from moneybin.services.categorization._shared import RuleAuthor
from moneybin.services.categorization.applier import MatchApplier
from moneybin.services.undo_dispatch import repo_for
from tests.moneybin.db_helpers import (
    add_categories,
    create_core_tables,
    name_account,
    seed_categories_view,
)


@pytest.fixture(autouse=True)
def _core_tables(db: Database) -> None:  # pyright: ignore[reportUnusedFunction]
    create_core_tables(db)
    add_categories(
        db,
        "Food & Drink",
        ("Food & Drink", "Coffee"),
        ("Shopping", "Online"),
        "Shopping",
        "Daycare",
        "Preschool",
        "Travel",
        "Entertainment",
        "Business",
        "Coffee",
        "z",
        "x",
        "y",
        "C",
        "Cat",
        "Transfer",
        ("Transfer", "Internal Transfer"),
    )


@pytest.fixture()
def applier(db: Database) -> MatchApplier:
    """MatchApplier bound to the test database."""
    return MatchApplier(db, audit=AuditService(db))


def _insert_txn(db: Database, transaction_id: str) -> None:
    """Insert a minimal core.fct_transactions row for write-path tests."""
    db.execute(
        "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
        "VALUES (?, -10, '2026-05-01')",
        [transaction_id],
    )


def _mark_live(db: Database, *transaction_ids: str) -> None:
    """Seed the curation resolver's liveness oracle with ``transaction_ids``.

    Resolution reads ``prep.int_transactions__matched`` (production: the
    fact's own id set) and passes ids through unchanged when it is absent, so
    a test of resolution needs it present.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS prep")
    db.execute(
        "CREATE TABLE IF NOT EXISTS prep.int_transactions__matched "
        "(transaction_id VARCHAR)"
    )
    for transaction_id in transaction_ids:
        db.execute(
            "INSERT INTO prep.int_transactions__matched (transaction_id) VALUES (?)",
            [transaction_id],
        )


# --- CategorizationRuleInput model contract --------------------------------


class TestCategorizationRuleInput:
    """Direct model contract for the typed rule-creation input."""

    @pytest.mark.unit
    def test_strips_whitespace_on_string_fields(self) -> None:
        item = CategorizationRuleInput(
            name="  Starbucks  ",
            merchant_pattern="  STARBUCKS  ",
            category="  Food & Drink  ",
        )
        assert item.name == "Starbucks"
        assert item.merchant_pattern == "STARBUCKS"
        assert item.category == "Food & Drink"

    @pytest.mark.unit
    def test_extra_fields_forbidden(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x",
                merchant_pattern="x",
                category="x",
                surprise="not allowed",  # type: ignore[call-arg]
            )

    @pytest.mark.unit
    def test_empty_name_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(name="", merchant_pattern="x", category="y")

    @pytest.mark.unit
    def test_empty_merchant_pattern_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(name="x", merchant_pattern="", category="y")

    @pytest.mark.unit
    def test_empty_category_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(name="x", merchant_pattern="y", category="")

    @pytest.mark.unit
    def test_name_max_length_enforced(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x" * 201,
                merchant_pattern="y",
                category="z",
            )

    @pytest.mark.unit
    def test_merchant_pattern_max_length_enforced(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x",
                merchant_pattern="y" * 501,
                category="z",
            )

    @pytest.mark.unit
    def test_priority_negative_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x",
                merchant_pattern="y",
                category="z",
                priority=-1,
            )

    @pytest.mark.unit
    def test_priority_above_ceiling_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x",
                merchant_pattern="y",
                category="z",
                priority=10_001,
            )

    @pytest.mark.unit
    def test_match_type_invalid_rejected(self) -> None:
        with pytest.raises(ValueError):
            CategorizationRuleInput(
                name="x",
                merchant_pattern="y",
                category="z",
                match_type="fuzzy",  # type: ignore[arg-type]
            )

    @pytest.mark.unit
    def test_default_priority_is_100(self) -> None:
        item = CategorizationRuleInput(
            name="x",
            merchant_pattern="y",
            category="z",
        )
        assert item.priority == 100

    @pytest.mark.unit
    def test_default_match_type_is_contains(self) -> None:
        item = CategorizationRuleInput(
            name="x",
            merchant_pattern="y",
            category="z",
        )
        assert item.match_type == "contains"


# --- validate_rule_items ---------------------------------------------------


class TestValidateRuleItems:
    """Boundary helper for transactions_categorize_rules_create."""

    @pytest.mark.unit
    def test_accepts_minimal_valid_row(self) -> None:
        items, errors = validate_rule_items([
            {
                "name": "Starbucks",
                "merchant_pattern": "STARBUCKS",
                "category": "Food & Drink",
            },
        ])
        assert errors == []
        assert len(items) == 1
        assert items[0].name == "Starbucks"
        assert items[0].match_type == "contains"  # default
        assert items[0].priority == 100  # default

    @pytest.mark.unit
    def test_accepts_full_row(self) -> None:
        items, errors = validate_rule_items([
            {
                "name": "Big Amazon",
                "merchant_pattern": "AMZN",
                "category": "Shopping",
                "subcategory": "Online",
                "match_type": "contains",
                "min_amount": 100,
                "max_amount": 1000,
                "account": "ACC001",
                "priority": 50,
            },
        ])
        assert errors == []
        assert items[0].priority == 50
        assert items[0].subcategory == "Online"
        assert items[0].account == "ACC001"

    @pytest.mark.unit
    def test_missing_required_field_records_error(self) -> None:
        items, errors = validate_rule_items([
            {"name": "", "merchant_pattern": "X", "category": "Y"},
        ])
        assert items == []
        assert len(errors) == 1
        assert errors[0]["name"] == "(missing)"
        assert "name" in errors[0]["reason"].lower()

    @pytest.mark.unit
    def test_invalid_match_type_records_error(self) -> None:
        items, errors = validate_rule_items([
            {
                "name": "X",
                "merchant_pattern": "Y",
                "category": "Z",
                "match_type": "fuzzy",
            },
        ])
        assert items == []
        assert len(errors) == 1
        assert "match_type" in errors[0]["reason"]

    @pytest.mark.unit
    def test_invalid_priority_records_error(self) -> None:
        items, errors = validate_rule_items([
            {"name": "X", "merchant_pattern": "Y", "category": "Z", "priority": "high"},
        ])
        assert items == []
        assert len(errors) == 1
        assert "priority" in errors[0]["reason"].lower()

    @pytest.mark.unit
    def test_non_dict_row_records_error(self) -> None:
        items, errors = validate_rule_items(["not a dict"])  # type: ignore[list-item]
        assert items == []
        assert errors[0]["name"] == "(missing)"

    @pytest.mark.unit
    def test_non_list_input_raises(self) -> None:
        with pytest.raises(ValueError, match="JSON array"):
            validate_rule_items("not a list")  # type: ignore[arg-type]


class TestCreateRules:
    """CategorizationService.create_rules — batch INSERT into app.categorization_rules."""

    @pytest.mark.unit
    def test_empty_input_returns_zero_counts(self, db: Database) -> None:
        result = CategorizationService(db).create_rules([], created_by="user")
        assert result.created == 0
        assert result.existing == 0
        assert not result.refused
        assert result.rule_ids == []

    @pytest.mark.unit
    @pytest.mark.parametrize("author", ["user", "ai"])
    def test_writes_rule_row_with_defaults(
        self, db: Database, author: RuleAuthor
    ) -> None:
        items = [
            CategorizationRuleInput(
                name="Starbucks",
                merchant_pattern="STARBUCKS",
                category="Food & Drink",
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by=author)

        assert result.created == 1
        assert len(result.rule_ids) == 1
        rule_id = result.rule_ids[0]
        assert len(rule_id) == 12  # 12-char UUID hex per identifiers.md

        row = db.execute(
            "SELECT name, merchant_pattern, match_type, category, subcategory, "
            "min_amount, max_amount, account_id, priority, is_active, created_by "
            "FROM app.categorization_rules WHERE rule_id = ?",
            [rule_id],
        ).fetchone()
        assert row is not None
        (name, pattern, mt, cat, sub, min_a, max_a, acct, prio, active, by) = row
        assert (name, pattern, mt, cat, sub) == (
            "Starbucks",
            "STARBUCKS",
            "contains",
            "Food & Drink",
            None,
        )
        assert (min_a, max_a, acct, prio) == (None, None, None, 100)
        assert active is True
        assert by == author

    @pytest.mark.unit
    def test_writes_full_rule_row(self, db: Database) -> None:
        name_account(db, "ACC001", "Checking")
        items = [
            CategorizationRuleInput(
                name="Big Amazon",
                merchant_pattern="AMZN",
                category="Shopping",
                subcategory="Online",
                match_type="contains",
                min_amount=100,
                max_amount=1000,
                account="checking",
                priority=50,
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")
        assert result.created == 1

        row = db.execute(
            "SELECT min_amount, max_amount, account_id, priority, subcategory "
            "FROM app.categorization_rules WHERE rule_id = ?",
            [result.rule_ids[0]],
        ).fetchone()
        assert row == (100, 1000, "ACC001", 50, "Online")

    @pytest.mark.unit
    def test_writes_multiple_rules(self, db: Database) -> None:
        items = [
            CategorizationRuleInput(
                name=f"R{i}",
                merchant_pattern=f"PATTERN{i}",
                category="Cat",
            )
            for i in range(3)
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")
        assert result.created == 3
        assert len(set(result.rule_ids)) == 3  # all unique

        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (3,)

    @pytest.mark.unit
    def test_a_failed_insert_rolls_back_the_whole_batch(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        original = CategorizationRulesRepo.insert

        def fail_on_r1(repo: CategorizationRulesRepo, **kwargs: Any) -> object:
            if kwargs["name"] == "R1":
                raise RuntimeError("injected failure for test")
            return original(repo, **kwargs)

        monkeypatch.setattr(CategorizationRulesRepo, "insert", fail_on_r1)
        items = [
            CategorizationRuleInput(
                name=f"R{i}", merchant_pattern=f"PATTERN{i}", category="Cat"
            )
            for i in range(3)
        ]

        with pytest.raises(RuntimeError):
            CategorizationService(db).create_rules(items, created_by="user")

        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (0,)

    @pytest.mark.unit
    def test_a_refused_batch_saves_nothing_and_lists_every_problem(
        self, db: Database
    ) -> None:
        service = CategorizationService(db)
        service.create_rules(
            [
                CategorizationRuleInput(
                    name="Coffee", merchant_pattern="STARBUCKS", category="Food & Drink"
                )
            ],
            created_by="user",
        )

        result = service.create_rules(
            [
                CategorizationRuleInput(
                    name="Fine", merchant_pattern="AMAZON", category="Shopping"
                ),
                CategorizationRuleInput(
                    name="Short", merchant_pattern="TO", category="Transfer"
                ),
                CategorizationRuleInput(
                    name="Lost",
                    merchant_pattern="NETFLIX",
                    category="Entertainment",
                    account="no-such-account",
                ),
                CategorizationRuleInput(
                    name="Clash", merchant_pattern="starbucks", category="Travel"
                ),
            ],
            created_by="user",
            problems=[{"name": "Broken", "reason": "category: Field required"}],
        )

        assert [problem["name"] for problem in result.problems] == [
            "Broken",
            "Short",
            "Lost",
        ]
        assert [conflict.proposed_name for conflict in result.conflicts] == ["Clash"]
        assert (result.created, result.rule_ids) == (0, [])
        assert db.execute("SELECT name FROM app.categorization_rules").fetchall() == [
            ("Coffee",)
        ]
        # The conflict still waits for a decision.
        assert service.conflicts.count_pending() == 1

    @pytest.mark.unit
    def test_an_unreadable_row_alone_refuses_the_batch(self, db: Database) -> None:
        result = CategorizationService(db).create_rules(
            [
                CategorizationRuleInput(
                    name="Fine", merchant_pattern="AMAZON", category="Shopping"
                )
            ],
            created_by="user",
            problems=[{"name": "Broken", "reason": "category: Field required"}],
        )

        assert result.refused
        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (0,)

    @pytest.mark.unit
    def test_retry_same_payload_is_idempotent(self, db: Database) -> None:
        """Re-running create_rules with the same payload reuses the existing rule_id."""
        svc = CategorizationService(db)
        name_account(db, "ACC001", "Checking")
        items = [
            CategorizationRuleInput(
                name="Starbucks",
                merchant_pattern="STARBUCKS",
                category="Food & Drink",
                subcategory="Coffee",
                min_amount=5,
                max_amount=50,
                account="checking",
            )
        ]
        first = svc.create_rules(items, created_by="user")
        second = svc.create_rules(items, created_by="user")

        assert first.created == 1
        assert first.existing == 0
        assert second.created == 0
        assert second.existing == 1
        assert first.rule_ids == second.rule_ids  # same rule_id returned
        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (1,)  # no duplicate row

    @pytest.mark.unit
    def test_same_rule_takes_the_new_name_and_priority(self, db: Database) -> None:
        """Name and priority are not identity, so the stored rule is updated."""
        svc = CategorizationService(db)
        first = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="Starbucks v1",
                    merchant_pattern="STARBUCKS",
                    category="Food & Drink",
                    priority=100,
                )
            ],
            created_by="user",
        )
        second = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="Starbucks renamed",
                    merchant_pattern="STARBUCKS",
                    category="Food & Drink",
                    priority=50,
                )
            ],
            created_by="user",
        )

        assert first.created == 1
        assert second.updated == 1
        assert first.rule_ids == second.rule_ids
        assert db.execute(
            "SELECT name, priority FROM app.categorization_rules"
        ).fetchall() == [("Starbucks renamed", 50)]

    @pytest.mark.unit
    def test_an_unnamed_target_keeps_the_stored_name(self, db: Database) -> None:
        """The AI tool sends no name, so a priority change must not lose it."""
        service = CategorizationService(db)
        service.create_rules(
            [
                CategorizationRuleInput(
                    name="My coffee",
                    merchant_pattern="STARBUCKS",
                    category="Food & Drink",
                )
            ],
            created_by="user",
        )
        plan = service.applier.plan_rule_targets(
            [
                RuleStateTarget(
                    rule_id=None,
                    state="present",
                    merchant_pattern="STARBUCKS",
                    match_type="contains",
                    category="Food & Drink",
                    priority=5,
                )
            ],
            created_by="mcp",
        )
        service.applier.apply_rule_targets(plan, actor="mcp")

        assert db.execute(
            "SELECT name, priority FROM app.categorization_rules"
        ).fetchall() == [("My coffee", 5)]

    @pytest.mark.unit
    def test_different_category_output_is_a_conflict(self, db: Database) -> None:
        """Same matcher, different category: refused rather than shadowed.

        Before MB-124 this created a second active rule that priority and
        creation order silently decided between, so one of the two had no
        effect. Full conflict coverage lives in
        ``test_categorization_rule_conflicts.py``.
        """
        svc = CategorizationService(db)
        first = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="r1",
                    merchant_pattern="AMZN",
                    category="Shopping",
                )
            ],
            created_by="user",
        )
        second = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="r2",
                    merchant_pattern="AMZN",
                    category="Business",
                )
            ],
            created_by="user",
        )

        assert first.created == 1
        assert second.created == 0
        assert len(second.conflicts) == 1
        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (1,)

    @pytest.mark.unit
    def test_a_deleted_rule_is_brought_back(self, db: Database) -> None:
        """Creating a soft-deleted rule again reactivates the same rule."""
        svc = CategorizationService(db)
        first = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="r1",
                    merchant_pattern="STARBUCKS",
                    category="Food & Drink",
                )
            ],
            created_by="user",
        )
        svc.deactivate_rule(first.rule_ids[0])

        second = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="r1",
                    merchant_pattern="STARBUCKS",
                    category="Food & Drink",
                )
            ],
            created_by="user",
        )

        assert second.updated == 1
        assert first.rule_ids == second.rule_ids
        assert db.execute(
            "SELECT is_active FROM app.categorization_rules"
        ).fetchall() == [(True,)]


class TestCreateRulesUnselectiveContainsGate:
    """create_rules refuses a direct `contains "TO"`-shaped rule (rules-create-gate).

    The MCP/CLI rule-creation path lets a caller author exactly the pattern
    the auto-rule proposer downgrades to `exact` — an agent filling
    merchant_pattern="TO", match_type="contains" would otherwise relabel
    STORE/AUTO/TOTAL as Internal Transfer. This shares one predicate
    (`_shared.is_unselective_contains`) with `AutoRuleService._invented_match_type`.
    """

    @pytest.mark.unit
    def test_refuses_short_contains_pattern(self, db: Database) -> None:
        name_account(db, "acct00000001", "Checking")
        items = [
            CategorizationRuleInput(
                name="Transfer TO",
                merchant_pattern="TO",
                category="Transfer",
                subcategory="Internal Transfer",
                match_type="contains",
                account="checking",
                min_amount=5.0,
                priority=7,
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")

        assert result.created == 0
        assert result.rule_ids == []
        [problem] = result.problems
        assert problem["name"] == "Transfer TO"
        assert "too short" in problem["reason"]

        row = db.execute("SELECT COUNT(*) FROM app.categorization_rules").fetchone()
        assert row == (0,)

    @pytest.mark.unit
    def test_allow_broad_overrides_the_refusal(self, db: Database) -> None:
        items = [
            CategorizationRuleInput(
                name="Transfer TO",
                merchant_pattern="TO",
                category="Transfer",
                subcategory="Internal Transfer",
                match_type="contains",
            )
        ]
        result = CategorizationService(db).create_rules(
            items, allow_broad=True, created_by="user"
        )

        assert result.created == 1
        assert not result.refused
        assert len(result.rule_ids) == 1

        row = db.execute(
            "SELECT merchant_pattern, match_type FROM app.categorization_rules "
            "WHERE rule_id = ?",
            [result.rule_ids[0]],
        ).fetchone()
        assert row == ("TO", "contains")

    @pytest.mark.unit
    def test_exact_short_pattern_is_not_gated(self, db: Database) -> None:
        """The floor is contains-only — `exact "TO"` needs no override."""
        items = [
            CategorizationRuleInput(
                name="Transfer TO exact",
                merchant_pattern="TO",
                category="Transfer",
                subcategory="Internal Transfer",
                match_type="exact",
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")

        assert result.created == 1
        assert not result.refused

    @pytest.mark.unit
    def test_normal_broad_contains_pattern_is_not_gated(self, db: Database) -> None:
        """A deliberately broad but selective pattern is never crying-wolf blocked."""
        items = [
            CategorizationRuleInput(
                name="Amazon",
                merchant_pattern="AMAZON",
                category="Shopping",
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")

        assert result.created == 1
        assert not result.refused

    @pytest.mark.unit
    def test_resubmitting_existing_broad_rule_is_idempotent_not_gated(
        self, db: Database
    ) -> None:
        """Re-submitting an already-active broad rule must hit the dedup path.

        The gate must not run before the existing-active-rule lookup: a rule
        created earlier with allow_broad=True (or one that predates this
        guard) is already in app.categorization_rules — no new risky INSERT
        would happen on resubmit, so refusing it only breaks the documented
        idempotency contract (docs/specs/moneybin-mcp.md).
        """
        svc = CategorizationService(db)
        items = [
            CategorizationRuleInput(
                name="Transfer TO",
                merchant_pattern="TO",
                category="Transfer",
                subcategory="Internal Transfer",
                match_type="contains",
            )
        ]
        first = svc.create_rules(items, allow_broad=True, created_by="user")
        assert first.created == 1
        original_rule_id = first.rule_ids[0]

        second = svc.create_rules(
            items, created_by="user"
        )  # no allow_broad on resubmit

        assert second.existing == 1
        assert second.created == 0
        assert second.rule_ids == [original_rule_id]
        assert not second.refused


class TestCreateRulesRecategorizedCount:
    """``create_rules(..., reapply=True)`` reports the post-commit sweep total."""

    @pytest.mark.unit
    def test_reapply_reports_the_sweep_total(self, db: Database) -> None:
        """Two uncategorized rows match the new rule; both get swept in."""
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, amount, transaction_date, description) VALUES "
            "('t1', -10, '2026-05-01', 'AMAZON MARKETPLACE'), "
            "('t2', -20, '2026-05-02', 'AMAZON PRIME')"
        )
        items = [
            CategorizationRuleInput(
                name="Amazon", merchant_pattern="AMAZON", category="Shopping"
            )
        ]
        result = CategorizationService(db).create_rules(
            items, reapply=True, created_by="user"
        )

        assert result.created == 1
        assert result.recategorized == 2

        row = db.execute(
            "SELECT COUNT(*) FROM app.transaction_categories WHERE category = 'Shopping'"
        ).fetchone()
        assert row == (2,)

    @pytest.mark.unit
    def test_reapply_counts_the_rule_pass_not_the_whole_cascade(
        self, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The sweep also runs merchant and provider passes; those rows are not rules'.

        Reporting the cascade total made a new rule look effective when only
        a merchant mapping matched (Codex on #649).
        """
        svc = CategorizationService(db)

        def sweep(*, include_provider_native: bool = True) -> dict[str, int]:
            return {
                "rule": 1,
                "merchant": 3,
                "plaid": 0,
                "source_category_map": 0,
                "total": 4,
            }

        monkeypatch.setattr(
            svc.orchestrator,  # the sweep's counts, not the insert, are under test
            "categorize_pending",
            sweep,
        )
        items = [
            CategorizationRuleInput(
                name="Amazon", merchant_pattern="AMAZON", category="Shopping"
            )
        ]

        result = svc.create_rules(items, reapply=True, created_by="user")

        assert result.created == 1
        assert result.recategorized == 1

    @pytest.mark.unit
    def test_recategorized_is_none_without_reapply(self, db: Database) -> None:
        items = [
            CategorizationRuleInput(
                name="Amazon", merchant_pattern="AMAZON", category="Shopping"
            )
        ]
        result = CategorizationService(db).create_rules(items, created_by="user")

        assert result.created == 1
        assert result.recategorized is None

    @pytest.mark.unit
    def test_recategorized_is_none_when_reapply_requested_but_nothing_created(
        self, db: Database
    ) -> None:
        """Every proposed rule was refused, so no sweep ran."""
        items = [
            CategorizationRuleInput(
                name="Transfer TO",
                merchant_pattern="TO",
                category="Transfer",
                match_type="contains",
            )
        ]
        result = CategorizationService(db).create_rules(
            items, reapply=True, created_by="user"
        )

        assert result.created == 0
        assert result.recategorized is None

    @pytest.mark.unit
    def test_recategorized_survives_to_payload(self, db: Database) -> None:
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, amount, transaction_date, description) VALUES "
            "('t1', -10, '2026-05-01', 'NETFLIX')"
        )
        items = [
            CategorizationRuleInput(
                name="Netflix", merchant_pattern="NETFLIX", category="Entertainment"
            )
        ]
        result = CategorizationService(db).create_rules(
            items, reapply=True, created_by="user"
        )

        payload = result.to_payload()
        assert payload.recategorized == result.recategorized == 1


class TestDeactivateRule:
    """CategorizationService.deactivate_rule — soft-delete a rule."""

    @pytest.mark.unit
    def test_returns_true_and_sets_inactive(self, db: Database) -> None:
        # Seed an active rule
        svc = CategorizationService(db)
        items = [
            CategorizationRuleInput(
                name="R1",
                merchant_pattern="PATTERN1",
                category="C",
            )
        ]
        rule_id = svc.create_rules(items, created_by="user").rule_ids[0]

        result = svc.deactivate_rule(rule_id)
        assert result is True

        row = db.execute(
            "SELECT is_active FROM app.categorization_rules WHERE rule_id = ?",
            [rule_id],
        ).fetchone()
        assert row == (False,)

    @pytest.mark.unit
    def test_returns_false_for_missing_rule(self, db: Database) -> None:
        # Ensure table exists by creating one rule, then ask for a different id.
        svc = CategorizationService(db)
        svc.create_rules(
            [
                CategorizationRuleInput(
                    name="x", merchant_pattern="xxxx", category="x"
                ),
            ],
            created_by="user",
        )
        assert svc.deactivate_rule("does-not-exist") is False

    @pytest.mark.unit
    def test_does_not_affect_other_rules(self, db: Database) -> None:
        svc = CategorizationService(db)
        items = [
            CategorizationRuleInput(
                name=f"R{i}",
                merchant_pattern=f"PATTERN{i}",
                category="C",
            )
            for i in range(3)
        ]
        ids = svc.create_rules(items, created_by="user").rule_ids

        svc.deactivate_rule(ids[1])

        rows = db.execute(
            "SELECT rule_id, is_active FROM app.categorization_rules ORDER BY rule_id"
        ).fetchall()
        active_states = dict(rows)
        assert active_states[ids[0]] is True
        assert active_states[ids[1]] is False
        assert active_states[ids[2]] is True


class TestCreateCategory:
    """MatchApplier.create_category — INSERT into app.user_categories."""

    @pytest.mark.unit
    def test_writes_user_category_and_returns_id(self, db: Database) -> None:
        cat_id = CategorizationService(db).applier.create_category(
            "Childcare",
            subcategory="Daycare",
            description="Kids daycare",
        )
        assert len(cat_id) == 12

        row = db.execute(
            "SELECT category, subcategory, description, is_active "
            "FROM app.user_categories WHERE category_id = ?",
            [cat_id],
        ).fetchone()
        assert row == ("Childcare", "Daycare", "Kids daycare", True)

    @pytest.mark.unit
    def test_top_level_only_category(self, db: Database) -> None:
        cat_id = CategorizationService(db).applier.create_category("Hobbies")
        row = db.execute(
            "SELECT subcategory, description FROM app.user_categories "
            "WHERE category_id = ?",
            [cat_id],
        ).fetchone()
        assert row == (None, None)

    @pytest.mark.unit
    def test_duplicate_raises_user_error(self, db: Database) -> None:
        svc = CategorizationService(db)
        svc.applier.create_category("Childcare", subcategory="Daycare")

        with pytest.raises(UserError) as exc_info:
            svc.applier.create_category("Childcare", subcategory="Daycare")

        assert exc_info.value.code == "taxonomy_category_already_exists"
        assert "Childcare" in exc_info.value.message
        assert "Daycare" in exc_info.value.message

    @pytest.mark.unit
    def test_duplicate_top_level_raises_user_error(self, db: Database) -> None:
        svc = CategorizationService(db)
        svc.applier.create_category("Hobbies")

        with pytest.raises(UserError) as exc_info:
            svc.applier.create_category("Hobbies")

        assert exc_info.value.code == "taxonomy_category_already_exists"
        assert "Hobbies" in exc_info.value.message


class TestToggleCategory:
    """MatchApplier.toggle_category — branches by category origin."""

    @pytest.mark.unit
    def test_default_category_writes_override(self, db: Database) -> None:
        seed_categories_view(db)
        CategorizationService(db).applier.toggle_category("FND", is_active=False)

        rows = db.execute(
            "SELECT category_id, is_active FROM app.category_overrides"
        ).fetchall()
        assert rows == [("FND", False)]

    @pytest.mark.unit
    def test_default_category_upserts_override(self, db: Database) -> None:
        """Toggling twice updates the existing override row, not appending."""
        seed_categories_view(db)
        svc = CategorizationService(db)
        svc.applier.toggle_category("FND", is_active=False)
        svc.applier.toggle_category("FND", is_active=True)

        rows = db.execute(
            "SELECT category_id, is_active FROM app.category_overrides"
        ).fetchall()
        assert rows == [("FND", True)]

    @pytest.mark.unit
    def test_user_category_updates_user_categories(self, db: Database) -> None:
        seed_categories_view(db)
        db.execute("""
            INSERT INTO app.user_categories
            (category_id, category, subcategory, is_active)
            VALUES ('CUSTOM1', 'Childcare', 'Daycare', true)
        """)

        CategorizationService(db).applier.toggle_category("CUSTOM1", is_active=False)

        row = db.execute(
            "SELECT is_active FROM app.user_categories WHERE category_id = ?",
            ["CUSTOM1"],
        ).fetchone()
        assert row == (False,)
        # User toggles must NOT touch the override table.
        count = db.execute("SELECT COUNT(*) FROM app.category_overrides").fetchone()
        assert count == (0,)

    @pytest.mark.unit
    def test_missing_category_raises_user_error(self, db: Database) -> None:
        seed_categories_view(db)
        with pytest.raises(UserError) as exc_info:
            CategorizationService(db).applier.toggle_category("NOPE", is_active=False)
        assert exc_info.value.code == "taxonomy_category_not_found"


class TestResolveCategoryId:
    """The shared resolve_category_id helper used by every writer."""

    @pytest.mark.unit
    def test_resolves_user_category(self, db: Database) -> None:
        from moneybin.services.categorization._shared import resolve_category_id

        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("ResolveMe", subcategory="Sub")

        assert resolve_category_id(db, "ResolveMe", "Sub") == cat_id

    @pytest.mark.unit
    def test_resolves_default_category(self, db: Database) -> None:
        from moneybin.services.categorization._shared import resolve_category_id

        # The module's `db` fixture doesn't seed defaults; seed FND here so the
        # core.dim_categories view exposes it, without the user category that
        # carries the same name.
        db.execute("DELETE FROM app.user_categories")
        seed_categories_view(db)
        assert resolve_category_id(db, "Food & Drink", None) == "FND"

    @pytest.mark.unit
    def test_returns_none_for_unknown_text(self, db: Database) -> None:
        from moneybin.services.categorization._shared import resolve_category_id

        assert resolve_category_id(db, "NeverDefined", None) is None

    @pytest.mark.unit
    def test_null_subcategory_matches_null(self, db: Database) -> None:
        from moneybin.services.categorization._shared import resolve_category_id

        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("TopLevel")  # subcategory IS NULL

        assert resolve_category_id(db, "TopLevel", None) == cat_id

    @pytest.mark.unit
    def test_null_does_not_match_non_null(self, db: Database) -> None:
        from moneybin.services.categorization._shared import resolve_category_id

        svc = CategorizationService(db)
        svc.applier.create_category("HasSub", subcategory="Specific")

        assert resolve_category_id(db, "HasSub", None) is None


class TestWriteCategorizationDualWrite:
    """Phase 1 dual-write: write_categorization + set_category_in_active_txn populate category_id."""

    @pytest.mark.unit
    def test_write_categorization_populates_category_id(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("Dual")
        db.execute(
            "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
            "VALUES ('txn-dual', -50, '2026-05-01')"
        )
        svc.applier.write_categorization(
            transaction_id="txn-dual",
            category="Dual",
            subcategory=None,
            categorized_by="user",
        )
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id = 'txn-dual'"
        ).fetchone()
        assert row == (cat_id,)

    @pytest.mark.unit
    def test_write_categorization_orphan_text_stays_null(self, db: Database) -> None:
        """Unresolvable category text writes a row with category_id IS NULL."""
        svc = CategorizationService(db)
        db.execute(
            "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
            "VALUES ('txn-orphan', -25, '2026-05-01')"
        )
        svc.applier.write_categorization(
            transaction_id="txn-orphan",
            category="NeverDefined",
            subcategory=None,
            categorized_by="ai",
            confidence=0.5,
        )
        row = db.execute(
            "SELECT category_id, category FROM app.transaction_categories "
            "WHERE transaction_id = 'txn-orphan'"
        ).fetchone()
        assert row == (None, "NeverDefined")

    @pytest.mark.unit
    def test_write_categorization_updates_category_id_on_conflict(
        self, db: Database
    ) -> None:
        """ON CONFLICT DO UPDATE must replace category_id alongside text."""
        svc = CategorizationService(db)
        svc.applier.create_category("First")
        second = svc.applier.create_category("Second")
        db.execute(
            "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
            "VALUES ('txn-conflict', -10, '2026-05-01')"
        )
        svc.applier.write_categorization(
            transaction_id="txn-conflict",
            category="First",
            subcategory=None,
            categorized_by="ai",
            confidence=0.4,
        )
        svc.applier.write_categorization(
            transaction_id="txn-conflict",
            category="Second",
            subcategory=None,
            categorized_by="user",
        )
        row = db.execute(
            "SELECT category, category_id FROM app.transaction_categories "
            "WHERE transaction_id = 'txn-conflict'"
        ).fetchone()
        assert row == ("Second", second)

    @pytest.mark.unit
    def test_set_category_in_active_txn_populates_category_id(
        self, db: Database
    ) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("ActiveTxn")
        db.execute(
            "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
            "VALUES ('txn-active', -75, '2026-05-01')"
        )
        svc.applier.set_category_in_active_txn(
            "txn-active",
            category="ActiveTxn",
            subcategory=None,
            actor="test-user",
        )
        row = db.execute(
            "SELECT category_id FROM app.transaction_categories "
            "WHERE transaction_id = 'txn-active'"
        ).fetchone()
        assert row == (cat_id,)


class TestSetCategoryResolvesSupersededId:
    """A category write against a superseded id resolves to the live transaction.

    Shares the seam ``TransactionService`` uses for notes, tags, and splits
    (issue #538).
    """

    @pytest.mark.unit
    def test_set_category_against_superseded_id_resolves_to_live_transaction(
        self, db: Database
    ) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("Reseated")
        db.execute(
            "INSERT INTO core.fct_transactions (transaction_id, amount, transaction_date) "
            "VALUES ('txn-live', -25, '2026-05-01')"
        )
        _mark_live(db, "txn-live")
        db.execute(
            "INSERT INTO app.transaction_id_aliases "
            "(old_transaction_id, new_transaction_id, created_at) "
            "VALUES ('txn-superseded', 'txn-live', CURRENT_TIMESTAMP)"
        )
        svc.applier.set_category_in_active_txn(
            "txn-superseded",
            category="Reseated",
            subcategory=None,
            actor="test-user",
        )
        row = db.execute(
            "SELECT transaction_id, category_id FROM app.transaction_categories"
        ).fetchone()
        assert row == ("txn-live", cat_id)

        # Acceptance criterion: the doctor's curation FK invariant stays
        # green — the category row lives on 'txn-live', which the anti-join
        # against core.fct_transactions can see.
        from moneybin.services.doctor_service import DoctorService

        report = DoctorService(db).run_all()
        fk_result = next(
            r for r in report.invariants if r.name == "app_transaction_categories_fk"
        )
        assert fk_result.status == "pass"

    @pytest.mark.unit
    def test_set_category_against_unresolvable_id_raises_user_error(
        self, db: Database
    ) -> None:
        svc = CategorizationService(db)
        svc.applier.create_category("Orphanable")
        _mark_live(db)  # oracle present, but without the referenced id
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            svc.applier.set_category_in_active_txn(
                "never-existed",
                category="Orphanable",
                subcategory=None,
                actor="test-user",
            )
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND
        count = db.execute("SELECT COUNT(*) FROM app.transaction_categories").fetchone()
        assert count == (0,)


class TestWriteCategorizationResolvesSupersededId:
    """The guarded engine write shares the curation resolution seam too.

    ``write_categorization``/``write_categorizations`` back the categorize-
    commit workflow and the rule/merchant engine passes — a superseded id
    supplied to either must land on the live transaction, not the dead one
    (issue #538).
    """

    @staticmethod
    def _seed_live_and_superseded(db: Database) -> None:
        db.execute(
            "INSERT INTO core.fct_transactions "
            "(transaction_id, amount, transaction_date) "
            "VALUES ('txn-live', -20, '2026-05-01')"
        )
        _mark_live(db, "txn-live")
        db.execute(
            "INSERT INTO app.transaction_id_aliases "
            "(old_transaction_id, new_transaction_id, created_at) "
            "VALUES ('txn-superseded', 'txn-live', CURRENT_TIMESTAMP)"
        )

    @pytest.mark.unit
    def test_write_categorization_against_superseded_id_resolves_to_live(
        self, db: Database
    ) -> None:
        self._seed_live_and_superseded(db)
        svc = CategorizationService(db)
        outcome = svc.applier.write_categorization(
            transaction_id="txn-superseded",
            category="Engine",
            subcategory=None,
            categorized_by="ai",
        )
        assert outcome.written is True
        row = db.execute(
            "SELECT transaction_id FROM app.transaction_categories"
        ).fetchone()
        assert row == ("txn-live",)

    @pytest.mark.unit
    def test_write_categorization_against_unresolvable_id_raises_user_error(
        self, db: Database
    ) -> None:
        svc = CategorizationService(db)
        _mark_live(db)  # oracle present, but without the referenced id
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            svc.applier.write_categorization(
                transaction_id="never-existed",
                category="Engine",
                subcategory=None,
                categorized_by="ai",
            )
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND

    @pytest.mark.unit
    def test_write_categorizations_batch_against_superseded_id_resolves_to_live(
        self, db: Database, applier: MatchApplier
    ) -> None:
        self._seed_live_and_superseded(db)
        written = applier.write_categorizations([
            {
                "transaction_id": "txn-superseded",
                "category": "Engine",
                "subcategory": None,
                "categorized_by": "rule",
                "merchant_id": None,
                "rule_id": None,
                "confidence": 1.0,
                "source_type": "internal",
            }
        ])
        assert written == {"txn-live"}
        row = db.execute(
            "SELECT transaction_id FROM app.transaction_categories"
        ).fetchone()
        assert row == ("txn-live",)

    @pytest.mark.unit
    def test_write_categorizations_batch_against_unresolvable_id_raises_user_error(
        self, db: Database, applier: MatchApplier
    ) -> None:
        _mark_live(db)  # oracle present, but without the referenced id
        with pytest.raises(UserError, match="transaction reference") as exc_info:
            applier.write_categorizations([
                {
                    "transaction_id": "never-existed",
                    "category": "Engine",
                    "subcategory": None,
                    "categorized_by": "rule",
                    "merchant_id": None,
                    "rule_id": None,
                    "confidence": 1.0,
                    "source_type": "internal",
                }
            ])
        assert exc_info.value.code == error_codes.TRANSACTION_REFERENCE_NOT_FOUND


class TestCreateRulesDualWrite:
    """Phase 1 dual-write: create_rules populates category_id on categorization_rules."""

    @pytest.mark.unit
    def test_create_rules_populates_category_id(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("RulesCat")
        result = svc.create_rules(
            [
                CategorizationRuleInput(
                    name="Resolved rule",
                    merchant_pattern="RULESCAT-PATTERN",
                    category="RulesCat",
                )
            ],
            created_by="user",
        )
        rule_id = result.rule_ids[0]
        row = db.execute(
            "SELECT category, category_id FROM app.categorization_rules "
            "WHERE rule_id = ?",
            [rule_id],
        ).fetchone()
        assert row == ("RulesCat", cat_id)

    @pytest.mark.unit
    def test_every_unknown_category_refuses_the_batch(self, db: Database) -> None:
        def rule(name: str, category: str) -> CategorizationRuleInput:
            return CategorizationRuleInput(
                name=name, merchant_pattern=f"{name} PATTERN", category=category
            )

        result = CategorizationService(db).create_rules(
            [rule("GOOD", "Shopping"), rule("TYPO", "Shoping"), rule("LOST", "Qqqq")],
            created_by="user",
        )

        assert [problem["name"] for problem in result.problems] == ["TYPO", "LOST"]
        assert "Shopping" in result.problems[0]["reason"]
        assert db.execute(
            "SELECT COUNT(*) FROM app.categorization_rules"
        ).fetchone() == (0,)

    @pytest.mark.unit
    def test_a_rule_kept_from_before_can_still_be_removed(self, db: Database) -> None:
        """Only a create or a change must name a category that exists."""
        db.execute(
            "INSERT INTO app.categorization_rules "
            "(rule_id, name, merchant_pattern, match_type, category, priority, "
            "is_active, created_by) "
            "VALUES ('r_old', 'Old', 'OLD', 'contains', 'Gone', 100, true, 'user')"
        )

        applier = CategorizationService(db).applier
        for state in ("inactive", "absent"):
            plan = applier.plan_rule_targets(
                [RuleStateTarget(rule_id="r_old", state=state)], created_by="user"
            )
            assert not plan.refused


class TestCreateMerchantDualWrite:
    """Phase 1 dual-write: create_merchant populates category_id on user_merchants."""

    @pytest.mark.unit
    def test_create_merchant_populates_category_id(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("Coffee Bars")
        merchant_id = svc.create_merchant(
            raw_pattern="STARBUCKS",
            canonical_name="Starbucks",
            match_type="contains",
            category="Coffee Bars",
            subcategory=None,
            created_by="user",
        )
        row = db.execute(
            "SELECT category_id FROM app.user_merchants WHERE merchant_id = ?",
            [merchant_id],
        ).fetchone()
        assert row == (cat_id,)

    @pytest.mark.unit
    def test_create_merchant_without_category_leaves_fk_null(
        self, db: Database
    ) -> None:
        """Merchants created without a default category have NULL text and NULL FK."""
        svc = CategorizationService(db)
        merchant_id = svc.create_merchant(
            raw_pattern="UNCATEGORIZED PATTERN",
            canonical_name="No-Category Merchant",
            match_type="contains",
            created_by="user",
        )
        row = db.execute(
            "SELECT category, category_id FROM app.user_merchants "
            "WHERE merchant_id = ?",
            [merchant_id],
        ).fetchone()
        assert row == (None, None)

    @pytest.mark.unit
    def test_create_merchant_refuses_a_subcategory_without_a_category(
        self, db: Database
    ) -> None:
        """A merchant's default mapping is the same pair, under the same rule.

        Unlike the two tests around it, this text is not merely unresolved-for-
        now: ``resolve_category_id`` short-circuits on a NULL category, so no
        later ``create_category`` can ever back this subcategory. The lookup
        that reuses a merchant (``_find_merchant``) also keys on
        ``category = ?``, which no NULL category satisfies — so the row is
        unreachable by the code meant to find it.
        """
        svc = CategorizationService(db)
        with pytest.raises(UserError, match="subcategory requires a category") as exc:
            svc.create_merchant(
                raw_pattern="ORPHAN PATTERN",
                canonical_name="Orphan Merchant",
                match_type="contains",
                subcategory="Coffee",
                created_by="user",
            )
        assert exc.value.code == error_codes.MUTATION_INVALID_INPUT

    @pytest.mark.unit
    @pytest.mark.parametrize("field", ["category", "subcategory"])
    def test_create_merchant_refuses_blank_category_text(
        self, db: Database, field: str
    ) -> None:
        """The blank-text rule reaches the merchant default, not just splits.

        A merchant's stored default is copied verbatim into
        ``app.transaction_categories`` by the ``categorize_pending`` sweep,
        which skips only on ``None`` — so whitespace text survives into
        ``core.fct_transactions.category``, where it renders as an empty cell
        that the queue filter's ``category IS NULL`` cannot
        see. That is the defect this PR closes elsewhere, and
        ``merchants create --default-category '   '`` reaches it unstripped.
        """
        svc = CategorizationService(db)
        kwargs: dict[str, Any] = (
            {"category": "Coffee"} if field == "subcategory" else {}
        )
        kwargs[field] = "   "
        with pytest.raises(UserError, match=f"{field} must be non-empty") as exc:
            svc.create_merchant(
                raw_pattern="BLANK PATTERN",
                canonical_name="Blank Merchant",
                match_type="contains",
                created_by="user",
                **kwargs,
            )
        assert exc.value.code == error_codes.MUTATION_INVALID_INPUT

    @pytest.mark.unit
    @pytest.mark.parametrize(
        ("category", "subcategory", "message"),
        [
            ("   ", None, "category must be non-empty"),
            ("x" * 101, None, "category exceeds 100 chars"),
            ("Food", "   ", "subcategory must be non-empty"),
            ("Food", "x" * 101, "subcategory exceeds 100 chars"),
        ],
    )
    def test_create_category_refuses_unusable_category_text(
        self,
        db: Database,
        category: str,
        subcategory: str | None,
        message: str,
    ) -> None:
        """The taxonomy itself is the surface this rule most has to hold on.

        Every other guarded write stores a category *reference*; this one
        stores the category. A blank row reaches ``core.dim_categories``, so
        ``categories list`` renders an empty name and
        ``resolve_category_id`` gains a row nothing can usefully match. The
        CLI turns ``--parent`` into the category and the argument into the
        subcategory, so ``categories create Coffee --parent '   '`` is the
        blank-parent shape and lands here as a blank ``category``.
        """
        svc = CategorizationService(db)
        before = db.execute("SELECT COUNT(*) FROM app.user_categories").fetchone()
        with pytest.raises(UserError, match=message) as exc:
            svc.applier.create_category(category, subcategory=subcategory, actor="cli")
        assert exc.value.code == error_codes.MUTATION_INVALID_INPUT
        remaining = db.execute("SELECT COUNT(*) FROM app.user_categories").fetchone()
        assert remaining == before

    @pytest.mark.unit
    def test_create_merchant_refuses_an_unknown_category(self, db: Database) -> None:
        with pytest.raises(UserError) as exc:
            CategorizationService(db).create_merchant(
                raw_pattern="MYSTERY MERCHANT",
                canonical_name="Mystery Merchant",
                match_type="contains",
                category="Shoping",
                created_by="user",
            )

        assert exc.value.code == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
        assert {"category": "Shopping", "subcategory": None} in (
            exc.value.details or {}
        )["close_matches"]
        assert db.execute("SELECT COUNT(*) FROM app.user_merchants").fetchone() == (0,)


class TestDeleteCategory:
    """MatchApplier.delete_category — hard-delete with refuse/cascade."""

    @pytest.mark.unit
    def test_deletes_unreferenced_user_category(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("TestCat")
        svc.applier.delete_category(cat_id)

        rows = db.execute(
            "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
        ).fetchall()
        assert rows == []

    @pytest.mark.unit
    def test_refuses_when_referenced_by_transactions(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("LinkedCat")
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, category_id, categorized_by) "
            "VALUES (?, ?, ?, 'user')",
            ["txn-test", "LinkedCat", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "transactions" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_budget(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("BudgetCat")
        db.execute(
            "INSERT INTO app.budgets "
            "(budget_id, category, category_id, monthly_amount, start_month) "
            "VALUES (?, ?, ?, ?, ?)",
            ["bdg-test", "BudgetCat", cat_id, "200.00", "2026-01"],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "budgets" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_merchant(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("MerchCat")
        db.execute(
            "INSERT INTO app.user_merchants "
            "(merchant_id, raw_pattern, match_type, canonical_name, "
            " category, category_id, created_by) "
            "VALUES (?, ?, 'contains', ?, 'MerchCat', ?, 'user')",
            ["mer-test01234", "starbucks", "Starbucks", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "merchants" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_split(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("SplitCat")
        db.execute(
            "INSERT INTO app.transaction_splits "
            "(split_id, transaction_id, amount, category, category_id, created_by) "
            "VALUES (?, ?, ?, 'SplitCat', ?, 'cli')",
            ["spl-test01234", "txn-split", "10.00", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "splits" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_rule(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("RuleCat")
        db.execute(
            "INSERT INTO app.categorization_rules "
            "(rule_id, name, merchant_pattern, match_type, "
            " category, category_id) "
            "VALUES (?, 'Rule Test', 'pattern', 'contains', 'RuleCat', ?)",
            ["rul-test01234", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "rules" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_proposed_rule(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("ProposedCat")
        db.execute(
            "INSERT INTO app.proposed_rules "
            "(proposed_rule_id, merchant_pattern, match_type, "
            " category, category_id, status) "
            "VALUES (?, 'pattern', 'contains', 'ProposedCat', ?, 'pending')",
            ["pro-test01234", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "proposed rules" in str(exc_info.value)

    @pytest.mark.unit
    def test_refuses_when_referenced_by_category_source_map(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("MappedCat")
        db.execute(
            "INSERT INTO app.category_source_map "
            "(source_type, source_origin, source_category_code, code_level, "
            "category_id) VALUES (?, ?, ?, ?, ?)",
            ["plaid", "", "FOOD_AND_DRINK_GROCERIES", "detailed", cat_id],
        )
        with pytest.raises(UserError) as exc_info:
            svc.applier.delete_category(cat_id)
        assert exc_info.value.code == "taxonomy_category_has_references"
        assert "source mappings" in str(exc_info.value)

    @pytest.mark.unit
    def test_force_cascades_transaction_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("ForceCat")
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, category_id, categorized_by) "
            "VALUES (?, ?, ?, 'user')",
            ["txn-force", "ForceCat", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories WHERE transaction_id = ?",
                ["txn-force"],
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_budget_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("BudgetForceCat")
        db.execute(
            "INSERT INTO app.budgets "
            "(budget_id, category, category_id, monthly_amount, start_month) "
            "VALUES (?, ?, ?, ?, ?)",
            ["bdg-force", "BudgetForceCat", cat_id, "100.00", "2026-01"],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.budgets WHERE budget_id = ?", ["bdg-force"]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_merchant_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("MerchForceCat")
        db.execute(
            "INSERT INTO app.user_merchants "
            "(merchant_id, raw_pattern, match_type, canonical_name, "
            " category, category_id, created_by) "
            "VALUES (?, ?, 'contains', ?, 'MerchForceCat', ?, 'user')",
            ["mer-force01234", "starbucks", "Starbucks", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.user_merchants WHERE merchant_id = ?",
                ["mer-force01234"],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_split_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("SplitForceCat")
        db.execute(
            "INSERT INTO app.transaction_splits "
            "(split_id, transaction_id, amount, category, category_id, created_by) "
            "VALUES (?, ?, ?, 'SplitForceCat', ?, 'cli')",
            ["spl-force01234", "txn-split-f", "10.00", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_splits WHERE split_id = ?",
                ["spl-force01234"],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_rule_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("RuleForceCat")
        db.execute(
            "INSERT INTO app.categorization_rules "
            "(rule_id, name, merchant_pattern, match_type, "
            " category, category_id) "
            "VALUES (?, 'Rule Force', 'pattern', 'contains', 'RuleForceCat', ?)",
            ["rul-force01234", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.categorization_rules WHERE rule_id = ?",
                ["rul-force01234"],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_proposed_rule_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("ProposedForceCat")
        db.execute(
            "INSERT INTO app.proposed_rules "
            "(proposed_rule_id, merchant_pattern, match_type, "
            " category, category_id, status) "
            "VALUES (?, 'pattern', 'contains', 'ProposedForceCat', ?, 'pending')",
            ["pro-force01234", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.proposed_rules WHERE proposed_rule_id = ?",
                ["pro-force01234"],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_force_cascades_category_source_map_references(self, db: Database) -> None:
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("MappedForceCat")
        db.execute(
            "INSERT INTO app.category_source_map "
            "(source_type, source_origin, source_category_code, code_level, "
            "category_id) VALUES (?, ?, ?, ?, ?)",
            ["plaid", "", "FOOD_AND_DRINK_GROCERIES", "detailed", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)

        assert (
            db.execute(
                "SELECT 1 FROM app.category_source_map WHERE source_category_code = ?",
                ["FOOD_AND_DRINK_GROCERIES"],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?", [cat_id]
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_subcategory_match_is_exact(self, db: Database) -> None:
        """Deleting (Childcare/Daycare) must not touch (Childcare/Preschool) refs."""
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("Childcare", subcategory="Daycare")
        preschool_id = svc.applier.create_category("Childcare", subcategory="Preschool")

        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, subcategory, category_id, categorized_by) "
            "VALUES (?, ?, ?, ?, 'user')",
            ["txn-preschool", "Childcare", "Preschool", preschool_id],
        )
        svc.applier.delete_category(cat_id)

        assert db.execute(
            "SELECT 1 FROM app.transaction_categories WHERE transaction_id = ?",
            ["txn-preschool"],
        ).fetchall() == [(1,)]

    @pytest.mark.unit
    def test_refuses_default_category(self, db: Database) -> None:
        seed_categories_view(db)
        with pytest.raises(UserError) as exc_info:
            CategorizationService(db).applier.delete_category("FND")
        assert exc_info.value.code == "taxonomy_category_is_default"

    @pytest.mark.unit
    def test_raises_for_unknown_category(self, db: Database) -> None:
        with pytest.raises(UserError) as exc_info:
            CategorizationService(db).applier.delete_category("does-not-exist")
        assert exc_info.value.code == "taxonomy_category_not_found"

    @pytest.mark.unit
    def test_unforced_delete_does_not_touch_refs(self, db: Database) -> None:
        """force=False on an unreferenced category must not run cascade DELETEs.

        Regression guard for the TOCTOU window where cascade DELETEs ran
        unconditionally after the refs-check, even when force=False. A
        concurrent INSERT between check and delete would have been silently
        clobbered. After the fix, cascade DELETEs only run when force=True.
        """
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("Untouchable")
        other_id = svc.applier.create_category("OtherCat")
        # Seed an unrelated row that references OtherCat (not Untouchable).
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, category_id, categorized_by) "
            "VALUES (?, ?, ?, 'user')",
            ["txn-bystander", "OtherCat", other_id],
        )
        svc.applier.delete_category(cat_id)
        # The bystander row must still be present — force=False didn't run
        # cascade DELETEs that could have raced with a concurrent INSERT.
        assert db.execute(
            "SELECT 1 FROM app.transaction_categories "
            "WHERE transaction_id = 'txn-bystander'"
        ).fetchall() == [(1,)]

    @pytest.mark.unit
    def test_cascade_is_atomic(self, db: Database) -> None:
        """All cascade DELETEs run inside a single transaction.

        Guards against the half-applied cascade where transaction_categories
        gets deleted but user_categories doesn't (leaving orphaned snapshot
        rows + a still-present category). Verified indirectly: after a
        successful force-delete the user_categories row is gone AND the
        cascade DELETE ran — both states are observable.
        """
        svc = CategorizationService(db)
        cat_id = svc.applier.create_category("AtomicCat")
        db.execute(
            "INSERT INTO app.transaction_categories "
            "(transaction_id, category, category_id, categorized_by) "
            "VALUES (?, ?, ?, 'user')",
            ["txn-atomic", "AtomicCat", cat_id],
        )
        svc.applier.delete_category(cat_id, force=True)
        assert (
            db.execute(
                "SELECT 1 FROM app.user_categories WHERE category_id = ?",
                [cat_id],
            ).fetchall()
            == []
        )
        assert (
            db.execute(
                "SELECT 1 FROM app.transaction_categories "
                "WHERE transaction_id = 'txn-atomic'"
            ).fetchall()
            == []
        )

    @pytest.mark.unit
    def test_delete_plan_source_mappings_sharing_code_are_each_restorable(
        self, db: Database, applier: MatchApplier
    ) -> None:
        """Two mappings sharing source_type/source_category_code stay distinct.

        Regression guard: the cascade-delete snapshot's key columns
        previously omitted ``source_subcategory_code`` — the table's actual
        third primary-key column — so both mappings collapsed to one
        ``target_id`` in the plan's ``source_mappings`` reference group,
        leaving the confirmation preview unable to tell them apart.
        """
        cat_id = CategorizationService(db).applier.create_category("SharedCodeCat")
        db.execute(
            "INSERT INTO app.category_source_map "
            "(source_type, source_origin, source_category_code, "
            " source_subcategory_code, code_level, category_id) "
            "VALUES (?, ?, ?, ?, 'detailed', ?)",
            ["plaid", "", "INCOME", "SALARY", cat_id],
        )
        db.execute(
            "INSERT INTO app.category_source_map "
            "(source_type, source_origin, source_category_code, "
            " source_subcategory_code, code_level, category_id) "
            "VALUES (?, ?, ?, ?, 'detailed', ?)",
            ["plaid", "", "INCOME", "BONUS", cat_id],
        )

        plan = applier.plan_category_delete(cat_id, force=True)
        source_group = next(
            group for group in plan.references if group.label == "source_mappings"
        )
        target_ids = {row.target_id for row in source_group.rows}
        assert len(target_ids) == 2, "each subcategory must keep its own identity"

        repo = CategorySourceMapRepo(db)
        events = repo.delete_by_category(cat_id, actor="test")
        assert len(events) == 2
        owner = repo_for("app", "category_source_map", db)
        for event in events:
            owner.undo_event(event, actor="test")

        rows = db.execute(
            "SELECT source_subcategory_code FROM app.category_source_map "
            "WHERE category_id = ? ORDER BY source_subcategory_code",
            [cat_id],
        ).fetchall()
        assert rows == [("BONUS",), ("SALARY",)]

    @pytest.mark.unit
    def test_delete_plan_source_mappings_differing_only_by_origin_stay_distinct(
        self, db: Database, applier: MatchApplier
    ) -> None:
        """Same type, term, and subcategory under two origins keep separate identities."""
        cat_id = CategorizationService(db).applier.create_category("SharedTermCat")
        for origin in ("chase_credit", "amex_gold"):
            db.execute(
                "INSERT INTO app.category_source_map "
                "(source_type, source_origin, source_category_code, "
                " source_subcategory_code, code_level, category_id) "
                "VALUES ('csv', ?, 'Coffee Shops', '', 'detailed', ?)",
                [origin, cat_id],
            )

        plan = applier.plan_category_delete(cat_id, force=True)
        source_group = next(
            group for group in plan.references if group.label == "source_mappings"
        )
        assert len({row.target_id for row in source_group.rows}) == 2


class TestWriteCategorizationSourceType:
    """MatchApplier.write_categorization persists source_type alongside categorized_by."""

    @pytest.mark.unit
    def test_write_persists_source_type(
        self, applier: MatchApplier, db: Database
    ) -> None:
        _insert_txn(db, "t1")  # existing helper in this file
        applier.write_categorization(
            transaction_id="t1",
            category="Coffee",
            subcategory=None,
            categorized_by="provider_native",
            source_type="plaid",
            confidence=0.90,
        )
        row = db.execute(
            "SELECT categorized_by, source_type FROM app.transaction_categories "
            "WHERE transaction_id='t1'"
        ).fetchone()
        assert row == ("provider_native", "plaid")

    @pytest.mark.unit
    def test_existing_writers_default_source_type_internal(
        self, applier: MatchApplier, db: Database
    ) -> None:
        _insert_txn(db, "t2")
        applier.write_categorization(
            transaction_id="t2",
            category="Coffee",
            subcategory=None,
            categorized_by="rule",
            rule_id="r1",
            confidence=1.0,
        )
        row = db.execute(
            "SELECT source_type FROM app.transaction_categories WHERE transaction_id='t2'"
        ).fetchone()
        assert row is not None
        assert row[0] == "internal"


class TestBatchCategorizationWrites:
    """Batch categorization avoids repeated lookup and diagnostic queries."""

    def test_reuses_category_resolution_for_matching_taxonomy_pairs(
        self, applier: MatchApplier, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _insert_txn(db, "batch-cache-1")
        _insert_txn(db, "batch-cache-2")
        resolved: list[tuple[str, str | None]] = []

        def resolve_once(
            _db: Database, category: str, subcategory: str | None
        ) -> str | None:
            resolved.append((category, subcategory))
            return None

        monkeypatch.setattr(
            "moneybin.services.categorization._shared.resolve_category_id",
            resolve_once,
        )

        written = applier.write_categorizations([
            {
                "transaction_id": "batch-cache-1",
                "category": "Dining",
                "subcategory": None,
                "categorized_by": "rule",
                "merchant_id": None,
                "rule_id": "r1",
                "confidence": 1.0,
                "source_type": "internal",
            },
            {
                "transaction_id": "batch-cache-2",
                "category": "Dining",
                "subcategory": None,
                "categorized_by": "rule",
                "merchant_id": None,
                "rule_id": "r1",
                "confidence": 1.0,
                "source_type": "internal",
            },
        ])

        assert written == {"batch-cache-1", "batch-cache-2"}
        assert resolved == [("Dining", None)]

    def test_a_skipped_batch_runs_a_fixed_number_of_queries(
        self, applier: MatchApplier, db: Database, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        for transaction_id in ("batch-skip-1", "batch-skip-2"):
            _insert_txn(db, transaction_id)
            _mark_live(db, transaction_id)
            applier.write_categorization(
                transaction_id=transaction_id,
                category="Protected",
                subcategory=None,
                categorized_by="user",
            )

        database_calls = 0
        execute = db.execute

        def count_execute(query: str, params: list[Any] | None = None) -> Any:
            nonlocal database_calls
            database_calls += 1
            return execute(query, params)

        monkeypatch.setattr(db, "execute", count_execute)
        written = applier.write_categorizations([
            {
                "transaction_id": "batch-skip-1",
                "category": "Attempt",
                "subcategory": None,
                "categorized_by": "ai",
                "merchant_id": None,
                "rule_id": None,
                "confidence": 0.5,
                "source_type": "internal",
            },
            {
                "transaction_id": "batch-skip-2",
                "category": "Attempt",
                "subcategory": None,
                "categorized_by": "ai",
                "merchant_id": None,
                "rule_id": None,
                "confidence": 0.5,
                "source_type": "internal",
            },
        ])

        assert written == set()
        # Two of these resolve live ids; none runs once per row.
        assert database_calls == 5


def test_taxonomy_target_batch_rolls_back_late_failure(
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A late merchant failure rolls back the preceding category and audits."""
    service = CategorizationService(db)
    targets = [
        CategoryStateTarget(
            state="present",
            category="Task 6 Atomic",
        ),
        MerchantStateTarget(
            state="present",
            raw_pattern="TASK 6 ATOMIC",
            canonical_name="Task 6 Atomic",
            category="Task 6 Atomic",
        ),
    ]

    def fail_insert(*args: object, **kwargs: object) -> object:
        raise RuntimeError("late taxonomy failure")

    monkeypatch.setattr(UserMerchantsRepo, "insert", fail_insert)
    with pytest.raises(RuntimeError, match="late taxonomy failure"):
        service.apply_taxonomy_targets(targets, actor="mcp")

    assert db.execute(
        "SELECT COUNT(*) FROM app.user_categories WHERE category = 'Task 6 Atomic'"
    ).fetchone() == (0,)
    assert db.execute(
        "SELECT COUNT(*) FROM app.audit_log "
        "WHERE action IN ('user_category.insert', 'user_merchant.insert') "
        "AND actor = 'mcp'"
    ).fetchone() == (0,)


def test_rule_target_plan_rejects_ambiguous_natural_key(db: Database) -> None:
    """Natural-key resolution never silently picks one duplicate rule."""
    repo = CategorizationRulesRepo(db, audit=AuditService(db))
    for name in ("Duplicate A", "Duplicate B"):
        repo.insert(
            name=name,
            merchant_pattern="DUPLICATE MERCHANT",
            match_type="contains",
            min_amount=None,
            max_amount=None,
            account_id=None,
            category="Shopping",
            subcategory=None,
            category_id=None,
            priority=100,
            created_by="user",
            actor="test",
        )

    plan = CategorizationService(db).applier.plan_rule_targets(
        [
            RuleStateTarget(
                rule_id=None,
                state="present",
                merchant_pattern="DUPLICATE MERCHANT",
                match_type="contains",
                category="Shopping",
                priority=100,
            )
        ],
        created_by="mcp",
    )
    error = plan.refusal_error()

    assert error.code == error_codes.MUTATION_INVALID_INPUT
    assert error.details is not None
    assert error.details["candidate_ids"] == sorted(
        row[0]
        for row in db.execute("SELECT rule_id FROM app.categorization_rules").fetchall()
    )


def test_rule_target_plan_properties_cover_only_mutations(db: Database) -> None:
    """Plan metadata distinguishes no-ops, soft changes, and hard deletes."""
    service = CategorizationService(db)
    created = service.create_rules(
        [
            CategorizationRuleInput(
                name="Unchanged",
                merchant_pattern="UNCHANGED MERCHANT",
                category="Shopping",
            ),
            CategorizationRuleInput(
                name="Deactivate",
                merchant_pattern="DEACTIVATE MERCHANT",
                category="Shopping",
            ),
            CategorizationRuleInput(
                name="Delete",
                merchant_pattern="DELETE MERCHANT",
                category="Shopping",
            ),
        ],
        created_by="user",
    )
    unchanged_id, deactivate_id, delete_id = created.rule_ids

    plan = service.applier.plan_rule_targets(
        [
            RuleStateTarget(
                rule_id=unchanged_id,
                state="present",
                merchant_pattern="UNCHANGED MERCHANT",
                match_type="contains",
                category="Shopping",
                priority=100,
            ),
            RuleStateTarget(rule_id=deactivate_id, state="inactive"),
            RuleStateTarget(rule_id=delete_id, state="absent"),
        ],
        created_by="mcp",
    )

    assert [item.action for item in plan.items] == [
        "noop",
        "deactivate",
        "delete",
    ]
    assert plan.resolved_ids == (deactivate_id, delete_id)
    assert plan.destructive is True


def test_apply_rule_targets_replans_and_preserves_request_order(db: Database) -> None:
    """Apply verifies the live plan and reports results in target order."""
    service = CategorizationService(db)
    created = service.create_rules(
        [
            CategorizationRuleInput(
                name="Deactivate",
                merchant_pattern="DEACTIVATE IN ORDER",
                category="Shopping",
            ),
            CategorizationRuleInput(
                name="Delete",
                merchant_pattern="DELETE IN ORDER",
                category="Shopping",
            ),
        ],
        created_by="user",
    )
    deactivate_id, delete_id = created.rule_ids
    plan = service.applier.plan_rule_targets(
        [
            RuleStateTarget(rule_id=deactivate_id, state="inactive"),
            RuleStateTarget(rule_id=delete_id, state="absent"),
            RuleStateTarget(rule_id="missing-rule", state="absent"),
        ],
        created_by="mcp",
    )
    verified: list[tuple[str, ...]] = []

    results = service.applier.apply_rule_targets(
        plan,
        actor="test",
        verify=lambda live: verified.append(live.resolved_ids),
    )

    assert verified == [(deactivate_id, delete_id)]
    assert [(result.rule_id, result.state, result.changed) for result in results] == [
        (deactivate_id, "inactive", True),
        (delete_id, "absent", True),
        (None, "absent", False),
    ]
    assert db.execute(
        "SELECT is_active FROM app.categorization_rules WHERE rule_id = ?",
        [deactivate_id],
    ).fetchone() == (False,)
    assert db.execute(
        "SELECT COUNT(*) FROM app.categorization_rules WHERE rule_id = ?",
        [delete_id],
    ).fetchone() == (0,)


def test_taxonomy_target_plan_rejects_ambiguous_merchant_natural_key(
    db: Database,
) -> None:
    """Natural-key taxonomy planning exposes every ambiguous merchant ID."""
    repo = UserMerchantsRepo(db, audit=AuditService(db))
    merchant_ids: list[str] = []
    for _ in range(2):
        event = repo.insert(
            raw_pattern="AMBIGUOUS MERCHANT",
            match_type="contains",
            canonical_name="Ambiguous Merchant",
            category=None,
            subcategory=None,
            category_id=None,
            created_by="user",
            exemplars=None,
            actor="test",
        )
        assert event.target_id is not None
        merchant_ids.append(event.target_id)

    with pytest.raises(UserError) as exc_info:
        CategorizationService(db).applier.plan_taxonomy_targets([
            MerchantStateTarget(
                state="present",
                raw_pattern="AMBIGUOUS MERCHANT",
                match_type="contains",
                canonical_name="Ambiguous Merchant",
            )
        ])

    assert exc_info.value.code == error_codes.MUTATION_AMBIGUOUS
    assert exc_info.value.details == {"candidate_ids": sorted(merchant_ids)}
