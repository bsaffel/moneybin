"""The one declaration of every review queue.

``moneybin review``, ``system_status`` and the MCP ``reviews`` summary take
their queues, names and counts from ``REVIEW_QUEUES``. A new queue needs an
entry here and its name in ``ReviewQueueKind``, which types the wire shapes.
Reading and deciding a row stay with each surface, since every queue keeps its
own fields; tests fail when a surface cannot read or decide a declared queue.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from moneybin.database import Database
    from moneybin.privacy.payloads.reviews import ReviewQueueKind

# The CLI reads this module to build its help text, so the services (and their
# import cost) load only when something is counted.


@dataclass(frozen=True, slots=True)
class ReviewQueue:
    """One queue of decisions waiting for a person."""

    kind: ReviewQueueKind
    cli_type: str
    """Its ``moneybin review --type`` value."""
    label: str
    count_field: str
    """Its key in ``moneybin review --output json``."""
    count_pending: Callable[[Database], int]
    count_history: Callable[[Database], int]
    is_suggestion: bool = False
    """Optional: skipping it leaves no figure or record wrong or incomplete.

    Counted apart from the queues that need the person.
    """


def _matches_pending(db: Database) -> int:
    from moneybin.services.matching_service import MatchingService

    return MatchingService(db).count_pending()


def _matches_history(db: Database) -> int:
    from moneybin.services.matching_service import MatchingService

    return len(MatchingService(db).get_log(limit=None))


def _investment_matches_pending(db: Database) -> int:
    from moneybin.services.investment_matching_service import InvestmentMatchingService

    return InvestmentMatchingService(db).count_pending()


def _investment_matches_history(db: Database) -> int:
    from moneybin.services.investment_matching_service import InvestmentMatchingService

    return InvestmentMatchingService(db).count_history()


def _categorization_pending(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return CategorizationService(db).queries.count_pending_review()


def _categorization_history(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return len(CategorizationService(db).review_decisions.history())


def _account_links_pending(db: Database) -> int:
    from moneybin.services.account_links_service import AccountLinksService

    return AccountLinksService(db).count_pending()


def _account_links_history(db: Database) -> int:
    from moneybin.services.account_links_service import AccountLinksService

    return len(AccountLinksService(db).history(limit=None))


def _merchant_links_pending(db: Database) -> int:
    from moneybin.services.merchant_links_service import MerchantLinksService

    return MerchantLinksService(db).count_pending()


def _merchant_links_history(db: Database) -> int:
    from moneybin.services.merchant_links_service import MerchantLinksService

    return len(MerchantLinksService(db).history(limit=None))


def _security_links_pending(db: Database) -> int:
    from moneybin.services.security_links_service import SecurityLinksService

    return SecurityLinksService(db).count_pending()


def _security_links_history(db: Database) -> int:
    from moneybin.services.security_links_service import SecurityLinksService

    return len(SecurityLinksService(db).history(limit=None))


def _account_names_pending(db: Database) -> int:
    from moneybin.services.account_name_reviews_service import AccountNameReviewsService

    return AccountNameReviewsService(db).count_pending()


def _account_names_history(db: Database) -> int:
    from moneybin.services.account_name_reviews_service import AccountNameReviewsService

    return AccountNameReviewsService(db).count_history()


def _rule_conflicts_pending(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return CategorizationService(db).conflicts.count_pending()


def _rule_conflicts_history(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return CategorizationService(db).conflicts.count_history()


def _source_categories_pending(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return len(CategorizationService(db).queries.list_unmapped_source_terms())


def _source_categories_history(db: Database) -> int:
    from moneybin.services.categorization import CategorizationService

    return len(CategorizationService(db).queries.list_source_term_mappings())


def _auto_rules_pending(db: Database) -> int:
    # Never `review()`: it scans every transaction to estimate each rule's reach.
    from moneybin.services.auto_rule_service import AutoRuleService

    return AutoRuleService(db).count_pending_proposals()


def _auto_rules_history(db: Database) -> int:
    from moneybin.services.auto_rule_service import AutoRuleService

    return AutoRuleService(db).count_proposal_history()


# The order they are shown and walked in; suggestions come last.
REVIEW_QUEUES: tuple[ReviewQueue, ...] = (
    ReviewQueue(
        kind="matches",
        cli_type="matches",
        label="Matches pending",
        count_field="matches_pending",
        count_pending=_matches_pending,
        count_history=_matches_history,
    ),
    ReviewQueue(
        kind="investment_matches",
        cli_type="investment-matches",
        label="Investment matches pending",
        count_field="investment_matches_pending",
        count_pending=_investment_matches_pending,
        count_history=_investment_matches_history,
    ),
    ReviewQueue(
        # Its CLI names predate the shared kind names.
        kind="categorization",
        cli_type="categorize",
        label="Categorization decisions pending",
        count_field="categorize_pending",
        count_pending=_categorization_pending,
        count_history=_categorization_history,
    ),
    ReviewQueue(
        kind="account_links",
        cli_type="account-links",
        label="Account-link decisions pending",
        count_field="account_links_pending",
        count_pending=_account_links_pending,
        count_history=_account_links_history,
    ),
    ReviewQueue(
        kind="merchant_links",
        cli_type="merchant-links",
        label="Merchant-link decisions pending",
        count_field="merchant_links_pending",
        count_pending=_merchant_links_pending,
        count_history=_merchant_links_history,
    ),
    ReviewQueue(
        kind="security_links",
        cli_type="security-links",
        label="Security-link decisions pending",
        count_field="security_links_pending",
        count_pending=_security_links_pending,
        count_history=_security_links_history,
    ),
    ReviewQueue(
        kind="account_names",
        cli_type="account-names",
        label="Account names to confirm",
        count_field="account_names_pending",
        count_pending=_account_names_pending,
        count_history=_account_names_history,
    ),
    ReviewQueue(
        kind="rule_conflicts",
        cli_type="rule-conflicts",
        label="Rule conflicts pending",
        count_field="rule_conflicts_pending",
        count_pending=_rule_conflicts_pending,
        count_history=_rule_conflicts_history,
    ),
    ReviewQueue(
        kind="source_categories",
        cli_type="source-categories",
        label="Imported category terms to map",
        count_field="source_categories_pending",
        count_pending=_source_categories_pending,
        count_history=_source_categories_history,
    ),
    ReviewQueue(
        kind="auto_rules",
        cli_type="auto-rules",
        label="Suggested automatic rules",
        count_field="auto_rules_pending",
        count_pending=_auto_rules_pending,
        count_history=_auto_rules_history,
        is_suggestion=True,
    ),
)

CLI_TYPE_HELP = " | ".join(["all", *(queue.cli_type for queue in REVIEW_QUEUES)])
