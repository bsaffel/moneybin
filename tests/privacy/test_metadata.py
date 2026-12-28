"""Metadata provenance binds redacted typed values to exact serialized output."""

from dataclasses import FrozenInstanceError, dataclass
from datetime import date
from decimal import Decimal
from typing import Annotated, Any

import pytest
from pydantic import BaseModel
from typing_extensions import TypedDict

from moneybin.privacy.introspection import PrivacyContractError
from moneybin.privacy.payloads.currency import FxRatePayload
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import build_envelope
from moneybin.protocol.pagination import decode_keyset_cursor, encode_keyset_cursor

AccountNumber = Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
Amount = Annotated[Decimal, DataClass.TXN_AMOUNT]


def test_next_step_has_exact_source_bound_provenance_without_changing_rendering() -> (
    None
):
    from moneybin.errors import NextStep
    from moneybin.privacy.metadata import (
        classified_next_step,
        classified_value,
        formatted_text,
        public_literal,
    )

    amount = classified_value(Decimal("12.50"), contract_type=Amount)
    step = classified_next_step(
        reason=formatted_text("inspecting {amount}", amount=amount),
        mcp=public_literal("reports()"),
        cli=("reports",),
        verb="Rerun",
    )
    assert step.for_mcp() == "Rerun reports() for inspecting 12.5"
    assert step.mcp_disclosure is not None
    assert step.mcp_disclosure.matches(step.for_mcp())
    assert step.mcp_disclosure.classes == frozenset({DataClass.TXN_AMOUNT})
    assert NextStep("browse", ("reports",), "reports()").mcp_disclosure is None
    assert "12.5" not in repr(step.mcp_disclosure)


@dataclass
class AccountMetadata:
    """A fully classified mutable source."""

    number: AccountNumber
    amount: Amount


@dataclass
class PartialMetadata:
    """An intentionally incomplete source contract."""

    amount: Amount
    unknown: str


class MetadataModel(BaseModel):
    """A Pydantic source containing a Critical identifier."""

    number: AccountNumber


class MetadataDict(TypedDict):
    """A closed mapping source containing a Critical identifier."""

    number: AccountNumber


def test_scalar_critical_value_is_masked_before_formatting() -> None:
    from moneybin.privacy.metadata import classified_value, formatted_text

    number = classified_value("1234567890", contract_type=AccountNumber)
    amount = classified_value(Decimal("12.50"), contract_type=Amount)
    text = formatted_text(
        "Account {number} has amount {amount}", number=number, amount=amount
    )
    assert number.value == "****7890"
    assert text.value == "Account ****7890 has amount 12.5"
    assert text.classes == frozenset({
        DataClass.ACCOUNT_IDENTIFIER,
        DataClass.TXN_AMOUNT,
    })
    assert not text.matches("Account 1234567890 has amount 12.5")


@pytest.mark.parametrize(
    "value,contract",
    [
        (AccountMetadata("1234567890", Decimal("12.50")), AccountMetadata),
        (MetadataModel(number="1234567890"), MetadataModel),
        ({"number": "1234567890"}, MetadataDict),
    ],
)
def test_structured_critical_values_use_shared_redaction(
    value: Any, contract: Any
) -> None:
    from moneybin.privacy.metadata import classified_value

    fact = classified_value(value, contract_type=contract)
    actual = fact.value
    assert isinstance(actual, dict)
    assert actual["number"] == "****7890"
    assert DataClass.ACCOUNT_IDENTIFIER in fact.classes


def test_mapping_and_sequence_compose_only_proven_components_and_union_classes() -> (
    None
):
    from moneybin.privacy.metadata import (
        classified_value,
        mapping_value,
        public_literal,
        sequence_value,
    )

    fact = mapping_value({
        "label": public_literal("Balance"),
        "amounts": sequence_value([
            classified_value(Decimal("1.25"), contract_type=Amount),
            classified_value("USD", contract_type=Annotated[str, DataClass.CURRENCY]),
        ]),
    })
    assert fact.value == {"label": "Balance", "amounts": [1.25, "USD"]}
    assert fact.classes == frozenset({DataClass.TXN_AMOUNT, DataClass.CURRENCY})
    assert fact.matches({"amounts": [Decimal("1.25"), "USD"], "label": "Balance"})


def test_public_literal_is_byte_bound_and_has_no_financial_classes() -> None:
    from moneybin.privacy.metadata import public_literal

    fact = public_literal("Run reports()")
    assert fact.classes == frozenset()
    assert fact.matches("Run reports()")
    assert not fact.matches("Run reports() ")


def test_facts_are_immutable_and_nested_reads_are_fresh_copies() -> None:
    from moneybin.privacy.metadata import (
        classified_value,
        mapping_value,
        sequence_value,
    )

    source = AccountMetadata("1234567890", Decimal("12.50"))
    item = classified_value(source, contract_type=AccountMetadata)
    fact = mapping_value({"items": sequence_value([item])})
    exposed: Any = fact.value
    assert fact.matches(exposed)
    exposed["items"][0]["number"] = "mutated-private-value"
    source.amount = Decimal("900.00")
    assert fact.value == {"items": [{"number": "****7890", "amount": 12.5}]}
    assert not fact.matches(exposed)
    assert not item.matches(source)
    with pytest.raises((FrozenInstanceError, AttributeError)):
        fact.classes = frozenset()  # pyright: ignore[reportAttributeAccessIssue]  # intentional immutability probe
    assert "12.5" not in repr(fact)
    assert "7890" not in repr(fact)


@pytest.mark.parametrize(
    "value,contract",
    [
        ("private", str),
        ({"private": "value"}, dict[str, str]),
        (PartialMetadata(Decimal("10"), "private"), PartialMetadata),
        ("private", Annotated[str, DataClass.ACCOUNT_IDENTIFIER, DataClass.CURRENCY]),
        ({"number": "1234567890", "extra": "private"}, MetadataDict),
    ],
)
def test_unknown_partial_ambiguous_or_extra_sources_fail_closed(
    value: Any, contract: Any
) -> None:
    from moneybin.privacy.metadata import classified_value

    with pytest.raises(PrivacyContractError):
        classified_value(value, contract_type=contract)


def test_unproven_input_cannot_become_public_through_composition() -> None:
    from moneybin.privacy.metadata import formatted_text, mapping_value, sequence_value

    for builder in (
        lambda: formatted_text("Private {value}", value="private-input"),  # type: ignore[arg-type]  # invalid provenance
        lambda: mapping_value({"value": "private-input"}),  # type: ignore[arg-type]  # invalid provenance
        lambda: sequence_value(["private-input"]),  # type: ignore[arg-type]  # invalid provenance
    ):
        with pytest.raises(PrivacyContractError):
            builder()


@pytest.mark.parametrize(
    "template", ["{value.__class__}", "{value[0]}", "{value!r}", "{value:>10}", "{}"]
)
def test_formatting_does_not_traverse_or_reinterpret_components(template: str) -> None:
    from moneybin.privacy.metadata import formatted_text, public_literal

    with pytest.raises(PrivacyContractError):
        formatted_text(template, value=public_literal("Reviewed"))  # type: ignore[arg-type]  # hostile template test


def test_encoded_safe_scope_preserves_existing_cursor_contract() -> None:
    from moneybin.privacy.metadata import classified_value, encoded_value, mapping_value

    scope = {"category": "Food"}

    def encoder(value: Any) -> str:
        return encode_keyset_cursor(
            namespace="synthetic", scope=value, snapshot=("b",), after=("a",), total=2
        )

    source = mapping_value({
        "category": classified_value(
            "Food", contract_type=Annotated[str, DataClass.CATEGORY]
        )
    })
    cursor = encoder(scope)
    fact = encoded_value(cursor, source, encoder)
    assert fact.value == cursor
    assert fact.classes == frozenset({DataClass.CATEGORY})
    rendered = fact.value
    assert isinstance(rendered, str)
    assert decode_keyset_cursor(rendered, namespace="synthetic", scope=scope).after == (
        "a",
    )


def test_encoded_original_cursor_refuses_critical_scope_that_requires_masking() -> None:
    from moneybin.privacy.metadata import classified_value, encoded_value, mapping_value

    def encoder(value: Any) -> str:
        return encode_keyset_cursor(
            namespace="synthetic", scope=value, snapshot=("b",), after=("a",), total=2
        )

    original = encoder({"account": "1234567890"})
    source = mapping_value({
        "account": classified_value("1234567890", contract_type=AccountNumber)
    })
    with pytest.raises(PrivacyContractError):
        encoded_value(original, source, encoder)


def test_fx_metadata_preserves_existing_financial_json_and_classes() -> None:
    from moneybin.privacy.metadata import classified_value

    value = FxRatePayload(
        "USD",
        "EUR",
        date(2026, 11, 1),
        date(2026, 10, 30),
        Decimal("0.92345678"),
        "synthetic",
    )
    fact = classified_value(value, contract_type=FxRatePayload)
    actual = fact.value
    assert isinstance(actual, dict)
    assert actual["rate"] == 0.92345678
    assert actual["requested_date"] == "2026-11-01"
    assert fact.classes == frozenset({
        DataClass.CURRENCY,
        DataClass.TXN_DATE,
        DataClass.TXN_TYPE,
    })
    assert fact.matches(value)


def test_nonfinite_values_cannot_gain_metadata_provenance() -> None:
    from moneybin.privacy.metadata import classified_value, public_literal

    with pytest.raises(PrivacyContractError):
        classified_value(
            float("nan"), contract_type=Annotated[float, DataClass.TXN_AMOUNT]
        )
    assert not public_literal("Reviewed").matches(float("inf"))


def test_manifest_is_internal_and_never_changes_public_wire_shape() -> None:
    from moneybin.privacy.metadata import public_literal, sequence_value

    envelope = build_envelope(data={"count": 1}, actions=["Run reports()"])
    wire = envelope.to_json()
    envelope.metadata_disclosures = {
        "actions": sequence_value([public_literal("Run reports()")])
    }
    assert envelope.to_json() == wire
    assert "metadata_disclosures" not in envelope.to_dict()
    assert "metadata_disclosures" not in repr(envelope)


def test_public_constructor_cannot_fabricate_provenance() -> None:
    from moneybin.privacy.metadata import ClassifiedValue

    with pytest.raises(TypeError):
        ClassifiedValue()
