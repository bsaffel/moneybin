"""Compose cash, investment, categorization, and identity review counts."""

from __future__ import annotations

from dataclasses import astuple, dataclass
from typing import Self

from moneybin.database import Database
from moneybin.services.account_links_service import AccountLinksService
from moneybin.services.account_name_reviews_service import AccountNameReviewsService
from moneybin.services.auto_rule_service import AutoRuleService
from moneybin.services.categorization import CategorizationService
from moneybin.services.investment_matching_service import InvestmentMatchingService
from moneybin.services.matching_service import MatchingService
from moneybin.services.merchant_links_service import MerchantLinksService
from moneybin.services.security_links_service import SecurityLinksService


@dataclass(frozen=True)
class ReviewStatus:
    """Pending counts for every review queue at a point in time.

    One field per ``ReviewQueueKind``; a test holds the two lists together.
    """

    matches_pending: int
    categorize_pending: int
    account_links_pending: int
    merchant_links_pending: int
    security_links_pending: int
    investment_matches_pending: int
    account_names_pending: int
    auto_rules_pending: int
    rule_conflicts_pending: int
    source_categories_pending: int

    @property
    def total(self) -> int:
        """Sum of all review queues."""
        return sum(astuple(self))


class ReviewService:
    """Compose the existing domain services into unified review counts."""

    def __init__(
        self,
        match_service: MatchingService,
        categorize_service: CategorizationService,
        account_links_service: AccountLinksService,
        merchant_links_service: MerchantLinksService,
        security_links_service: SecurityLinksService,
        investment_matching_service: InvestmentMatchingService,
        account_name_reviews_service: AccountNameReviewsService,
        auto_rule_service: AutoRuleService,
    ) -> None:
        """Bind to existing services."""
        self._match_service = match_service
        self._categorize_service = categorize_service
        self._account_links_service = account_links_service
        self._merchant_links_service = merchant_links_service
        self._security_links_service = security_links_service
        self._investment_matching_service = investment_matching_service
        self._account_name_reviews_service = account_name_reviews_service
        self._auto_rule_service = auto_rule_service

    @classmethod
    def for_database(cls, db: Database) -> Self:
        """Bind to the default services over one connection."""
        return cls(
            match_service=MatchingService(db),
            categorize_service=CategorizationService(db),
            account_links_service=AccountLinksService(db),
            merchant_links_service=MerchantLinksService(db),
            security_links_service=SecurityLinksService(db),
            investment_matching_service=InvestmentMatchingService(db),
            account_name_reviews_service=AccountNameReviewsService(db),
            auto_rule_service=AutoRuleService(db),
        )

    def status(self) -> ReviewStatus:
        """Return current queue counts for all review domains."""
        return ReviewStatus(
            matches_pending=self._match_service.count_pending(),
            categorize_pending=self._categorize_service.count_pending_review(),
            account_links_pending=self._account_links_service.count_pending(),
            merchant_links_pending=self._merchant_links_service.count_pending(),
            security_links_pending=self._security_links_service.count_pending(),
            investment_matches_pending=self._investment_matching_service.count_pending(),
            account_names_pending=self._account_name_reviews_service.count_pending(),
            auto_rules_pending=self._auto_rule_service.count_pending_proposals(),
            rule_conflicts_pending=self._categorize_service.count_rule_conflicts(),
            source_categories_pending=len(
                self._categorize_service.list_unmapped_source_terms()
            ),
        )
