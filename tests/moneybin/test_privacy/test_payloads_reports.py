"""Typed payload contracts for the internal report catalog runner."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from datetime import date
from decimal import Decimal
from types import MappingProxyType
from typing import Any, cast, get_args, get_origin, get_type_hints

import pytest
from jsonschema import validate as validate_json_schema
from jsonschema.exceptions import ValidationError as JSONSchemaValidationError
from pydantic import JsonValue, TypeAdapter, ValidationError

from moneybin.database import Database
from moneybin.privacy.introspection import derive_tier
from moneybin.privacy.payloads.reports import (
    ReportCatalogEntry,
    ReportCatalogPayload,
    ReportOutputColumn,
    ReportResultPayload,
    ReportsPayload,
)
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.protocol.envelope import build_envelope
from moneybin.reports._framework.catalog import (
    ReportCatalog,
    catalog_to_payload,
    result_to_payload,
)
from moneybin.reports._framework.contract import (
    OutputColumn,
    ParamSpec,
    ReportQuery,
    ReportSemantics,
    ReportSpec,
)
from moneybin.reports._framework.execute import (
    CatalogReportResult,
    build_catalog_execution,
    redact_catalog_execution,
)
from moneybin.tables import TableRef


def _unused_runner(db: Database, **params: object) -> ReportQuery:  # contract handle
    """Never invoked — these tests only exercise catalog metadata."""
    raise NotImplementedError


_SEMANTICS = ReportSemantics(
    unit="currency",
    currency="summary.display_currency",
    sign="positive absolute outflow",
    kind="flow",
    valuation_basis="transaction amount",
    fx_basis="no FX conversion",
    time_basis="calendar month",
    denominator=None,
    comparison_window="prior calendar month",
    exclusions=("transfers",),
    provenance=("reports.spending",),
)
#: What a user-created report stores: MoneyBin cannot derive financial
#: interpretation from an arbitrary SELECT, so it says so rather than guessing.
_UNKNOWN_SEMANTICS = ReportSemantics(
    unit=None,
    currency=None,
    sign=None,
    kind="unknown",
    valuation_basis=None,
    fx_basis=None,
    time_basis=None,
    denominator=None,
    comparison_window=None,
    exclusions=(),
    provenance=(),
)
_COLUMNS = (
    OutputColumn("date", "Calendar date.", DataClass.TXN_DATE),
    OutputColumn("amount", "Signed money amount.", DataClass.TXN_AMOUNT),
)
_SPEC = ReportSpec(
    report_id="core:spending_trend",
    name="spending_trend",
    description="Monthly spending totals.",
    view=TableRef("reports", "spending_trend"),
    runner=_unused_runner,
    params=(
        ParamSpec(
            "from_month",
            str | None,
            None,
            False,
            "Inclusive lower month bound.",
            DataClass.TXN_DATE,
        ),
        ParamSpec(
            "category",
            str | None,
            None,
            False,
            "Optional category filter.",
            DataClass.CATEGORY,
        ),
    ),
    columns=_COLUMNS,
    semantics=_SEMANTICS,
    classes={column.name: column.data_class for column in _COLUMNS},
    examples=('reports(report_id="core:spending_trend")',),
)
_CATALOG_RESULT = CatalogReportResult(
    report_id="core:spending_trend",
    parameters=MappingProxyType({
        "from_month": "2026-07",
        "categories": MappingProxyType({"food": ("groceries", "dining")}),
        "account_ids": ("****2222",),
    }),
    semantics=_SEMANTICS,
    provenance=_SEMANTICS.provenance,
    records=[{"date": date(2026, 7, 1), "amount": Decimal("42.50")}],
    columns=["date", "amount"],
    output_classes={"date": DataClass.TXN_DATE, "amount": DataClass.TXN_AMOUNT},
    tier=Tier.HIGH,
    total_count=1,
    truncated=False,
    period="2026-07",
)


def test_reports_payload_is_a_tagged_union() -> None:
    schema = TypeAdapter(ReportsPayload).json_schema()

    discriminator = schema["discriminator"]
    assert discriminator["propertyName"] == "kind"
    assert set(discriminator["mapping"]) == {"catalog", "result"}


def test_catalog_entry_includes_complete_static_metadata() -> None:
    payload = catalog_to_payload(ReportCatalog((_SPEC,)), None)

    assert isinstance(payload, ReportCatalogPayload)
    entry = payload.reports[0]
    assert entry.report_id == "core:spending_trend"
    assert entry.description == "Monthly spending totals."
    assert entry.parameter_schema == {
        "additionalProperties": False,
        "properties": {
            "category": {
                "anyOf": [{"type": "string"}, {"type": "null"}],
                "default": None,
                "description": "Optional category filter.",
            },
            "from_month": {
                "anyOf": [{"type": "string"}, {"type": "null"}],
                "default": None,
                "description": "Inclusive lower month bound.",
            },
        },
        "type": "object",
    }
    assert entry.parameter_classes == {
        "from_month": "txn_date",
        "category": "category",
    }
    assert entry.examples == ['reports(report_id="core:spending_trend")']
    assert [(column.name, column.description) for column in entry.columns] == [
        ("date", "Calendar date."),
        ("amount", "Signed money amount."),
    ]
    assert entry.output_classes == {"date": "txn_date", "amount": "txn_amount"}
    assert entry.semantics.provenance == ("reports.spending",)


def test_catalog_unannotated_parameter_accepts_any_json_value() -> None:
    spec = replace(
        _SPEC,
        params=(
            ParamSpec(
                "raw",
                None,
                None,
                False,
                "Any JSON value.",
                DataClass.AGGREGATE,
            ),
        ),
    )

    schema = (
        catalog_to_payload(ReportCatalog((spec,)), None).reports[0].parameter_schema
    )
    properties = cast(dict[str, dict[str, JsonValue]], schema["properties"])

    assert schema["additionalProperties"] is False
    assert "type" not in properties["raw"]
    validate_json_schema({"raw": {"nested": [1, True, None]}}, schema)
    with pytest.raises(JSONSchemaValidationError):
        validate_json_schema({"unexpected": 1}, schema)


def test_catalog_entry_rejects_output_class_mismatch() -> None:
    semantics = catalog_to_payload(ReportCatalog((_SPEC,)), None).reports[0].semantics

    with pytest.raises(ValidationError, match="columns and output_classes"):
        ReportCatalogEntry(
            report_id="core:spending_trend",
            name="spending_trend",
            tier="builtin",
            description="Monthly spending totals.",
            parameter_schema={},
            parameter_classes={},
            examples=[],
            columns=[
                ReportOutputColumn(
                    name="date",
                    description="Calendar date.",
                    data_class="txn_date",
                ),
            ],
            output_classes={"date": "txn_amount"},
            semantics=semantics,
        )


def test_catalog_entry_rejects_duplicate_output_columns() -> None:
    semantics = catalog_to_payload(ReportCatalog((_SPEC,)), None).reports[0].semantics

    with pytest.raises(ValidationError, match="duplicate output column"):
        ReportCatalogEntry(
            report_id="core:spending_trend",
            name="spending_trend",
            tier="builtin",
            description="Monthly spending totals.",
            parameter_schema={},
            parameter_classes={},
            examples=[],
            columns=[
                ReportOutputColumn(
                    name="date",
                    description="Calendar date.",
                    data_class="txn_date",
                ),
                ReportOutputColumn(
                    name="date",
                    description="Duplicate date.",
                    data_class="txn_date",
                ),
            ],
            output_classes={"date": "txn_date"},
            semantics=semantics,
        )


def test_result_repeats_semantics_provenance_and_runtime_classification() -> None:
    payload = result_to_payload(_CATALOG_RESULT)

    assert isinstance(payload, ReportResultPayload)
    assert payload.kind == "result"
    assert payload.report_id == "core:spending_trend"
    assert payload.semantics.provenance == ("reports.spending",)
    assert [(column.name, column.data_class) for column in payload.columns] == [
        ("date", "txn_date"),
        ("amount", "txn_amount"),
    ]
    assert payload.sensitivity == "high"
    assert payload.count == 1
    assert payload.truncated is False


def test_a_user_report_projects_explicitly_unknown_semantics() -> None:
    """The payload must be able to say "unknown" rather than omit the field.

    An agent reading ``sign: "natural"`` on a report whose author flipped the
    sign gets a confidently wrong answer — worse than getting none. Defaulting
    these fields would publish a claim about the user's query nobody made.
    """
    result = replace(
        _CATALOG_RESULT,
        report_id="user:r0123456789ab",
        semantics=_UNKNOWN_SEMANTICS,
        provenance=(),
    )

    payload = result_to_payload(result)

    assert payload.semantics.kind == "unknown"
    assert payload.semantics.unit is None
    assert payload.semantics.sign is None
    assert payload.semantics.time_basis is None
    assert payload.semantics.provenance == ()


def test_result_parameters_thaw_only_safe_frozen_json_shapes() -> None:
    payload = result_to_payload(_CATALOG_RESULT)

    assert payload.parameters == {
        "from_month": "2026-07",
        "categories": {"food": ["groceries", "dining"]},
        "account_ids": ["****2222"],
    }
    assert isinstance(payload.parameters["categories"], dict)
    assert isinstance(payload.parameters["account_ids"], list)


def test_result_payload_preserves_runtime_numeric_and_date_types() -> None:
    payload = result_to_payload(_CATALOG_RESULT)
    envelope = build_envelope(
        data=payload,
        returned_count=len(payload.rows),
        total_count=_CATALOG_RESULT.total_count,
    )
    encoded = json.loads(envelope.to_json())

    assert isinstance(encoded["data"]["rows"][0]["amount"], float)
    assert encoded["data"]["rows"][0]["amount"] == 42.5
    assert encoded["data"]["rows"][0]["date"] == "2026-07-01"
    assert envelope.summary.returned_count == 1
    assert envelope.summary.total_count == 1
    assert envelope.summary.has_more is False


def test_result_payload_explicit_count_overrides_multiple_list_fields() -> None:
    result = replace(
        _CATALOG_RESULT,
        records=[
            {"date": date(2026, 7, 1), "amount": Decimal("42.50")},
            {"date": date(2026, 7, 2), "amount": Decimal("10.00")},
        ],
        total_count=2,
    )
    payload = result_to_payload(result)

    envelope = build_envelope(
        data=payload,
        returned_count=len(payload.rows),
        total_count=result.total_count,
    )

    assert envelope.summary.returned_count == 2
    assert envelope.summary.total_count == 2
    assert envelope.summary.has_more is False


def test_result_payload_explicit_count_marks_truncated_result() -> None:
    result = replace(
        _CATALOG_RESULT,
        records=[
            {"date": date(2026, 7, 1), "amount": Decimal("42.50")},
            {"date": date(2026, 7, 2), "amount": Decimal("10.00")},
        ],
        total_count=3,
        truncated=True,
    )
    payload = result_to_payload(result)

    envelope = build_envelope(
        data=payload,
        returned_count=len(payload.rows),
        total_count=result.total_count,
    )

    assert envelope.summary.returned_count == 2
    assert envelope.summary.total_count == 3
    assert envelope.summary.has_more is True


def test_result_payload_explicit_count_preserves_zero_limit_result() -> None:
    result = replace(
        _CATALOG_RESULT,
        records=[],
        total_count=1,
        truncated=True,
    )
    payload = result_to_payload(result)

    envelope = build_envelope(
        data=payload,
        returned_count=len(payload.rows),
        total_count=result.total_count,
    )

    assert envelope.summary.returned_count == 0
    assert envelope.summary.total_count == 1
    assert envelope.summary.has_more is True


def test_result_row_contract_is_not_falsely_annotated_as_aggregate() -> None:
    hints = get_type_hints(ReportResultPayload, include_extras=True)
    rows_type = hints["rows"]

    assert get_origin(rows_type) is list
    assert get_args(rows_type) == (dict[str, Any],)
    assert derive_tier(ReportResultPayload) is Tier.LOW


def test_result_payload_never_recovers_raw_account_parameter_values() -> None:
    raw_account_id = "acct-raw-123456789012"
    spec = ReportSpec(
        report_id="test:accounts",
        name="accounts",
        description="Account-scoped report.",
        view=TableRef("reports", "test_accounts"),
        runner=_unused_runner,
        params=(
            ParamSpec(
                "account_ids",
                list[str],
                None,
                True,
                "Account IDs.",
                DataClass.ACCOUNT_IDENTIFIER,
            ),
            ParamSpec(
                "account_refs",
                dict[str, str],
                None,
                True,
                "Account reference mapping.",
                DataClass.ACCOUNT_IDENTIFIER,
            ),
        ),
        columns=(OutputColumn("value", "Aggregate value.", DataClass.AGGREGATE),),
        semantics=_SEMANTICS,
        classes={"value": DataClass.AGGREGATE},
        examples=(),
    )
    execution = build_catalog_execution(
        spec,
        parameters=cast(
            Mapping[str, JsonValue],
            {
                "account_ids": [raw_account_id],
                "account_refs": {raw_account_id: "source-account-99990000"},
            },
        ),
        records=[{"value": 1}],
        columns=["value"],
        sql=None,
        column_types=[],
        max_rows=100,
    )
    result = redact_catalog_execution(spec, execution)

    payload = result_to_payload(result)
    serialized = build_envelope(data=payload).to_json()

    assert payload.parameters == {
        "account_ids": ["****9012"],
        "account_refs": {"entry_count": 1, "redacted": True},
    }
    assert raw_account_id not in serialized
    assert "source-account-99990000" not in serialized
    assert payload.sensitivity == "low"
