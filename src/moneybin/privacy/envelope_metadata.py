"""Provenance for summary fields with existing typed disclosure contracts."""

import json
from datetime import date
from typing import Annotated

from pydantic import TypeAdapter, ValidationError

from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.metadata import ClassifiedValue, classified_value, sequence_value
from moneybin.privacy.payloads.currency import FxRatePayload
from moneybin.privacy.payloads.sync_completeness import SyncCompleteness
from moneybin.privacy.payloads.withheld_total import WithheldTotal
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import PayloadEncoder, SummaryMeta, render_period

_RATE_ADAPTER = TypeAdapter(FxRatePayload)
_RATE_FIELDS = frozenset(FxRatePayload.__annotations__)


def period_disclosure(
    start: date | None, end: date | None
) -> dict[str, ClassifiedValue]:
    """Attest ``summary.period`` from the date filters it words."""
    period = render_period(start, end)
    if period is None:
        return {}
    return {
        "summary.period": classified_value(
            period, contract_type=Annotated[str, DataClass.TXN_DATE]
        )
    }


def summary_disclosures(summary: SummaryMeta) -> dict[str, ClassifiedValue]:
    """Attest only emitted currency/coverage fields; prose needs its source."""
    facts: dict[str, ClassifiedValue] = {}
    if summary.home_currency is not None:
        facts["summary.home_currency"] = classified_value(
            summary.home_currency, contract_type=Annotated[str, DataClass.CURRENCY]
        )
    if summary.sync_completeness is not None:
        facts["summary.sync_completeness"] = classified_value(
            summary.sync_completeness, contract_type=SyncCompleteness
        )
    if summary.withheld_total is not None:
        facts["summary.withheld_total"] = classified_value(
            summary.withheld_total, contract_type=WithheldTotal
        )
    if summary.applied_rates:
        rates: list[ClassifiedValue] = []
        for value in summary.applied_rates:
            if frozenset(value) != _RATE_FIELDS:
                raise PrivacyContractError("Rate provenance has unknown fields.")
            try:
                source = _RATE_ADAPTER.validate_json(
                    json.dumps(value, cls=PayloadEncoder, allow_nan=False)
                )
                fact = classified_value(source, contract_type=FxRatePayload)
            except (ValidationError, ValueError, TypeError):
                raise PrivacyContractError("Rate provenance is invalid.") from None
            if not fact.matches(value):
                raise PrivacyContractError("Rate provenance changed its wire value.")
            rates.append(fact)
        facts["summary.applied_rates"] = sequence_value(rates)
    return facts
