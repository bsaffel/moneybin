# src/moneybin/services/budget_service.py
"""Budget management service.

Business logic for setting budget targets and checking spending against
them. Consumed by both MCP tools and CLI commands.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.payloads.budget import (
    BudgetCategoryStatusRow,
    BudgetSetPayload,
    BudgetStatusPayload,
)
from moneybin.repositories.budgets_repo import BudgetsRepo
from moneybin.services._validators import validate_category_text
from moneybin.services.audit_service import AuditService
from moneybin.services.categorization._shared import require_category_id
from moneybin.services.profile_settings_service import ProfileSettingsService
from moneybin.tables import (
    BUDGETS,
    CATEGORIES,
    FCT_TRANSACTIONS,
    TRANSACTION_CATEGORIES,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class BudgetSetResult:
    """Result of setting a budget target."""

    category: str
    monthly_amount: Decimal
    action: Literal["created", "updated"]
    start_month: str

    def to_payload(self) -> BudgetSetPayload:
        """Convert to a typed BudgetSetPayload for MCP/CLI envelopes."""
        return BudgetSetPayload(
            category=self.category,
            monthly_amount=self.monthly_amount,
            action=self.action,
            start_month=self.start_month,
        )


class BudgetService:
    """Budget management operations."""

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Initialize BudgetService with an open Database connection.

        Composes :class:`BudgetsRepo` for audited ``app.budgets`` writes
        (Invariant 10), sharing this service's ``AuditService``.
        """
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._budgets_repo = BudgetsRepo(db, audit=self._audit)

    def set_budget(
        self,
        category: str,
        monthly_amount: Decimal,
        start_month: str | None = None,
        *,
        actor: str,
    ) -> BudgetSetResult:
        """Create or update a budget target for a category.

        If a budget already exists for this category with an overlapping
        date range, it is updated. Otherwise a new budget is created.

        Args:
            category: Spending category name.
            monthly_amount: Monthly spending target in USD.
            start_month: First active month (YYYY-MM). Defaults to current
                month.
            actor: Audit actor recorded on the ``budget.set`` event
                (``"cli"`` / ``"mcp"``).

        Returns:
            BudgetSetResult indicating whether the budget was created or
            updated.
        """
        try:
            validate_category_text(category, "category")
        except ValueError as exc:
            raise UserError(str(exc), code=error_codes.MUTATION_INVALID_INPUT) from exc
        # Budgets are top-level only, so no subcategory.
        category_id = require_category_id(self._db, category, None)

        if start_month is None:
            start_month = ProfileSettingsService(self._db).today().strftime("%Y-%m")

        # Check for existing budget with overlapping date range. Select its
        # start_month too: an overlap can match a budget whose window opened in a
        # different month than the request, and update() does not rewrite
        # start_month — so the result must report the row's stored value, not the
        # request argument.
        check_sql = f"""
            SELECT budget_id, start_month
            FROM {BUDGETS.full_name}
            WHERE category_id = ?
              AND start_month <= ?
              AND (end_month IS NULL OR end_month >= ?)
            ORDER BY start_month DESC
        """
        result = self._db.execute(check_sql, [category_id, start_month, start_month])
        existing = result.fetchone()

        if existing:
            # Name the columns explicitly so a future SELECT-list change can't
            # silently shift which value lands where (check_sql selects
            # budget_id, start_month in that order).
            existing_budget_id, existing_start_month = (
                str(existing[0]),
                str(existing[1]),
            )
            self._budgets_repo.update(
                existing_budget_id,
                monthly_amount=monthly_amount,
                actor=actor,
            )
            action = "updated"
            result_start_month = existing_start_month  # the affected row's window
        else:
            self._budgets_repo.insert(
                category_id=category_id,
                monthly_amount=monthly_amount,
                start_month=start_month,
                actor=actor,
            )
            action = "created"
            result_start_month = start_month

        logger.info(f"Budget {action} for category")
        return BudgetSetResult(
            category=category,
            monthly_amount=monthly_amount,
            action=action,
            start_month=result_start_month,
        )

    def status(self, month: str | None = None) -> BudgetStatusPayload:
        """Get budget vs actual spending for a month.

        Joins budget targets with actual spending aggregated from
        fct_transactions + transaction_categories.

        Args:
            month: Month to check (YYYY-MM). Defaults to current month.

        Returns:
            BudgetStatusPayload with per-category budget status.
        """
        if month is None:
            month = ProfileSettingsService(self._db).today().strftime("%Y-%m")

        sql = f"""
            SELECT
                bc.category,
                b.monthly_amount AS budget,
                COALESCE(SUM(ABS(t.amount)), 0) AS spent
            FROM {BUDGETS.full_name} b
            JOIN {CATEGORIES.full_name} bc
                ON bc.category_id = b.category_id
            -- A budget also covers the subcategories of its category.
            LEFT JOIN {CATEGORIES.full_name} sc
                ON sc.category = bc.category
            LEFT JOIN {TRANSACTION_CATEGORIES.full_name} c
                ON c.category_id = sc.category_id
            LEFT JOIN {FCT_TRANSACTIONS.full_name} t
                ON c.transaction_id = t.transaction_id
                AND t.transaction_year_month = ?
                AND t.amount < 0
            WHERE b.start_month <= ?
              AND (b.end_month IS NULL OR b.end_month >= ?)
            GROUP BY bc.category, b.monthly_amount
            ORDER BY bc.category
        """

        result = self._db.execute(sql, [month, month, month])
        rows = result.fetchall()

        categories: list[BudgetCategoryStatusRow] = []
        for row in rows:
            budget_amount = Decimal(str(row[1]))
            spent = Decimal(str(row[2]))
            remaining = budget_amount - spent

            if spent > budget_amount:
                status: Literal["OK", "WARNING", "OVER"] = "OVER"
            elif spent > budget_amount * Decimal("0.8"):
                status = "WARNING"
            else:
                status = "OK"

            categories.append(
                BudgetCategoryStatusRow(
                    category=str(row[0]),
                    budget=budget_amount,
                    spent=spent,
                    remaining=remaining,
                    status=status,
                )
            )

        logger.info(f"Budget status: {len(categories)} categories for {month}")
        return BudgetStatusPayload(categories=categories, month=month)
