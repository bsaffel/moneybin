"""Summary provenance follows the existing currency and coverage contracts."""

from datetime import date
from decimal import Decimal

import pytest

from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.payloads.currency import FxRatePayload
from moneybin.privacy.payloads.sync_completeness import SyncCompleteness
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import SummaryMeta, serialize_payload


def test_summary_provenance_matches_emitted_values_and_existing_classes() -> None:
    from moneybin.privacy.envelope_metadata import summary_disclosures

    rate = FxRatePayload(
        "EUR", "USD", date(2026, 1, 4), date(2026, 1, 2), Decimal("1.25"), "daily"
    )
    summary = SummaryMeta(
        total_count=1,
        returned_count=1,
        home_currency="USD",
        applied_rates=[serialize_payload(rate)],
        sync_completeness=SyncCompleteness(complete=True, reasons=()),
    )
    facts = summary_disclosures(summary)
    wire = summary.to_dict()
    assert set(facts) == {
        "summary.home_currency",
        "summary.applied_rates",
        "summary.sync_completeness",
    }
    for key, fact in facts.items():
        assert fact.matches(wire[key.removeprefix("summary.")])
    assert facts["summary.applied_rates"].classes == frozenset({
        DataClass.CURRENCY,
        DataClass.TXN_DATE,
        DataClass.TXN_TYPE,
    })
    assert facts["summary.home_currency"].classes == frozenset({DataClass.CURRENCY})


def test_omitted_fields_have_no_witness_and_arbitrary_text_is_not_classified() -> None:
    from moneybin.privacy.envelope_metadata import summary_disclosures

    summary = SummaryMeta(
        total_count=0,
        returned_count=0,
        period="private window",
        degraded=True,
        degraded_reason="private reason",
        applied_rates=[],
    )
    assert summary_disclosures(summary) == {}


@pytest.mark.parametrize(
    "change", [{"extra": "unclassified"}, {"rate_date": "not-a-date"}, {"rate": "NaN"}]
)
def test_malformed_rate_provenance_refuses(change: dict[str, object]) -> None:
    from moneybin.privacy.envelope_metadata import summary_disclosures

    rate = {
        "from_currency": "EUR",
        "to_currency": "USD",
        "requested_date": "2026-01-04",
        "rate_date": "2026-01-02",
        "rate": "1.25",
        "source": "daily",
        **change,
    }
    with pytest.raises(PrivacyContractError):
        summary_disclosures(SummaryMeta(0, 0, applied_rates=[rate]))


def test_normalization_cannot_attest_different_wire_values() -> None:
    from moneybin.privacy.envelope_metadata import summary_disclosures

    rate = {
        "from_currency": "EUR",
        "to_currency": "USD",
        "requested_date": "2026-01-04",
        "rate_date": "2026-01-02",
        "rate": "1.25",
        "source": "daily",
    }
    with pytest.raises(PrivacyContractError):
        summary_disclosures(SummaryMeta(0, 0, applied_rates=[rate]))
