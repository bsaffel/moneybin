"""Bounded disclosure terms do not transfer between recipients or purposes."""

from datetime import UTC, datetime, timedelta

import pytest

from moneybin.privacy.authorization import (
    DISCLOSURE_POLICY_VERSION,
    DisclosureDeniedError,
    VerifiedConnection,
    authorize_disclosure,
)
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.services.remote_access.models import GrantApproval

_NOW = datetime(2026, 11, 8, tzinfo=UTC)


def connection(**changes: str) -> VerifiedConnection:
    values = {
        "issuer": "https://identity.example.test",
        "subject": "synthetic-owner",
        "client_id": "synthetic-client",
        "connection_id": "synthetic-connection",
        "resource": "https://remote.example.test/mcp",
    }
    return VerifiedConnection(**(values | changes))


def approval(*classes: DataClass) -> GrantApproval:
    return GrantApproval(
        connection=connection(),
        operations=frozenset({"reports.read"}),
        classes=frozenset(classes),
        purpose="Personal analysis",
        expires_at=_NOW + timedelta(hours=1),
        policy_version=DISCLOSURE_POLICY_VERSION,
    )


def test_low_classes_still_require_current_recipient_and_approval() -> None:
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(),
            frozenset({DataClass.CURRENCY}),
            "Personal analysis",
            _NOW,
            approval=None,
        )
    authorize_disclosure(
        connection(),
        frozenset({DataClass.CURRENCY}),
        "Personal analysis",
        _NOW,
        approval=approval(),
    )


@pytest.mark.parametrize(
    "data_class", [item for item in DataClass if item.tier in (Tier.MEDIUM, Tier.HIGH)]
)
def test_medium_high_classes_require_explicit_current_terms(
    data_class: DataClass,
) -> None:
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(),
            frozenset({data_class}),
            "Personal analysis",
            _NOW,
            approval=approval(),
        )
    authorize_disclosure(
        connection(),
        frozenset({data_class}),
        "Personal analysis",
        _NOW,
        approval=approval(data_class),
    )


@pytest.mark.parametrize(
    "field", ["issuer", "subject", "client_id", "connection_id", "resource"]
)
def test_disclosure_refuses_a_different_verified_recipient(field: str) -> None:
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(**{field: "another-recipient"}),
            frozenset({DataClass.BALANCE}),
            "Personal analysis",
            _NOW,
            approval=approval(DataClass.BALANCE),
        )


@pytest.mark.parametrize(
    "change", ["expired", "purpose", "policy", "naive-clock", "empty-classes"]
)
def test_missing_or_stale_disclosure_terms_deny(change: str) -> None:
    grant = approval(DataClass.BALANCE)
    now = _NOW
    purpose = "Personal analysis"
    classes: frozenset[DataClass] = frozenset({DataClass.BALANCE})
    if change == "expired":
        assert grant.expires_at is not None
        now = grant.expires_at
    elif change == "purpose":
        purpose = "Another purpose"
    elif change == "policy":
        grant = grant.model_copy(update={"policy_version": "obsolete-policy"})
    elif change == "naive-clock":
        now = _NOW.replace(tzinfo=None)
    else:
        classes = frozenset()
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(connection(), classes, purpose, now, approval=grant)


def test_mixed_classes_never_release_an_approved_subset() -> None:
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(),
            frozenset({DataClass.BALANCE, DataClass.DESCRIPTION}),
            "Personal analysis",
            _NOW,
            approval=approval(DataClass.BALANCE),
        )


def test_refusal_contains_no_recipient_or_purpose_values() -> None:
    with pytest.raises(DisclosureDeniedError) as error:
        authorize_disclosure(
            connection(subject="private-owner-sentinel"),
            frozenset({DataClass.BALANCE}),
            "private-purpose-sentinel",
            _NOW,
            approval=approval(DataClass.BALANCE),
        )
    assert "private-" not in str(error.value)


def test_disclosure_requires_explicit_remembered_approval_for_no_expiry() -> None:
    grant = approval(
        DataClass.AGGREGATE,
        DataClass.BALANCE,
        DataClass.TXN_AMOUNT,
        DataClass.INCOME_AMOUNT,
    )
    classes = frozenset({DataClass.BALANCE})
    later = _NOW + timedelta(days=365)
    invalid = grant.model_copy(update={"expires_at": None})
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(), classes, grant.purpose, later, approval=invalid
        )
    remembered = GrantApproval.model_validate({
        **invalid.model_dump(),
        "remembered": True,
    })
    authorize_disclosure(
        connection(), classes, grant.purpose, later, approval=remembered
    )
    with pytest.raises(DisclosureDeniedError):
        authorize_disclosure(
            connection(client_id="other"),
            classes,
            grant.purpose,
            later,
            approval=remembered,
        )
