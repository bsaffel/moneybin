"""Tests for ReviewService — unified queue counts."""

from unittest.mock import MagicMock

from moneybin.services.review_service import ReviewService, ReviewStatus


def _make_review_service(
    matches: int = 0,
    categorize: int = 0,
    account_links: int = 0,
    merchant_links: int = 0,
    security_links: int = 0,
    account_names: int = 0,
) -> ReviewService:
    """Factory that wires five mock services into a ReviewService."""
    match_service = MagicMock()
    match_service.count_pending.return_value = matches
    cat_service = MagicMock()
    cat_service.count_pending_review.return_value = categorize
    links_service = MagicMock()
    links_service.count_pending.return_value = account_links
    merchant_links_service = MagicMock()
    merchant_links_service.count_pending.return_value = merchant_links
    security_links_service = MagicMock()
    security_links_service.count_pending.return_value = security_links
    investment_service = MagicMock()
    investment_service.count_pending.return_value = 0
    account_names_service = MagicMock()
    account_names_service.count_pending.return_value = account_names

    return ReviewService(
        match_service=match_service,
        categorize_service=cat_service,
        account_links_service=links_service,
        merchant_links_service=merchant_links_service,
        security_links_service=security_links_service,
        investment_matching_service=investment_service,
        account_name_reviews_service=account_names_service,
    )


def test_review_status_counts_all_queues() -> None:
    svc = _make_review_service(
        matches=3, categorize=12, account_links=0, merchant_links=0
    )
    status = svc.status()

    assert isinstance(status, ReviewStatus)
    assert status.matches_pending == 3
    assert status.categorize_pending == 12
    assert status.account_links_pending == 0
    assert status.merchant_links_pending == 0
    assert status.security_links_pending == 0
    assert status.total == 15


def test_review_status_zero_queues() -> None:
    svc = _make_review_service()
    status = svc.status()

    assert status.total == 0
    assert status.matches_pending == 0
    assert status.categorize_pending == 0
    assert status.account_links_pending == 0
    assert status.merchant_links_pending == 0
    assert status.security_links_pending == 0


def test_review_status_delegates_to_services() -> None:
    """Each service method is called exactly once."""
    match_service = MagicMock()
    match_service.count_pending.return_value = 5
    cat_service = MagicMock()
    cat_service.count_pending_review.return_value = 7
    links_service = MagicMock()
    links_service.count_pending.return_value = 2
    merchant_links_service = MagicMock()
    merchant_links_service.count_pending.return_value = 1
    security_links_service = MagicMock()
    security_links_service.count_pending.return_value = 6
    investment_service = MagicMock()
    investment_service.count_pending.return_value = 0
    account_names_service = MagicMock()
    account_names_service.count_pending.return_value = 0

    svc = ReviewService(
        match_service=match_service,
        categorize_service=cat_service,
        account_links_service=links_service,
        merchant_links_service=merchant_links_service,
        security_links_service=security_links_service,
        investment_matching_service=investment_service,
        account_name_reviews_service=account_names_service,
    )
    svc.status()

    match_service.count_pending.assert_called_once()
    cat_service.count_pending_review.assert_called_once()
    links_service.count_pending.assert_called_once()
    merchant_links_service.count_pending.assert_called_once()
    security_links_service.count_pending.assert_called_once()


def test_review_status_includes_account_links_pending() -> None:
    """account_links_pending is counted and included in total."""
    svc = _make_review_service(account_links=4)
    status = svc.status()

    assert status.account_links_pending == 4
    assert status.total == 4


def test_review_status_includes_merchant_links_pending() -> None:
    """merchant_links_pending is counted and included in total."""
    svc = _make_review_service(merchant_links=7)
    status = svc.status()

    assert status.merchant_links_pending == 7
    assert status.total == 7


def test_review_status_includes_security_links_pending() -> None:
    """security_links_pending is counted and included in total."""
    svc = _make_review_service(security_links=3)
    status = svc.status()

    assert status.security_links_pending == 3
    assert status.total == 3


def test_review_status_includes_account_names_pending() -> None:
    """Accounts to name are counted and included in total."""
    status = _make_review_service(account_names=2).status()

    assert status.account_names_pending == 2
    assert status.total == 2


def test_review_status_total_sums_all_five_queues() -> None:
    """Total sums matches + categorize + account_links + merchant_links + security_links pending."""
    svc = _make_review_service(
        matches=2, categorize=3, account_links=5, merchant_links=4, security_links=6
    )
    status = svc.status()

    assert status.total == 20  # 2 + 3 + 5 + 4 + 6
