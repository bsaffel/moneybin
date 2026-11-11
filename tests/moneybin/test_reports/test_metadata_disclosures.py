"""Report metadata retains source evidence through the shared privacy boundary."""

from contextlib import nullcontext
from dataclasses import replace
from datetime import date
from typing import Any
from unittest.mock import MagicMock

import pytest

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import NextStep
from moneybin.mcp.remote.egress import (
    RemoteEgressDeniedError,
    _authorize_metadata,  # pyright: ignore[reportPrivateUsage]  # canonical strict metadata boundary
)
from moneybin.mcp.tools.reports import reports
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.catalog import ReportCatalog
from moneybin.reports._framework.contract import OutputColumn, Runner
from moneybin.reports._framework.execute import (
    build_catalog_execution,
    convert_execution,
    redact_catalog_execution,
)
from moneybin.reports._framework.registry import spec_of
from moneybin.reports.definitions import ALL_REPORTS
from moneybin.reports.definitions.net_worth import net_worth
from moneybin.services.currency_service import (
    CurrencyService,
    MissingRate,
    RateUnavailableError,
)
from moneybin.tables import FCT_TRANSACTIONS
from tests.moneybin.db_helpers import seed_pending_dedup_pair
from tests.moneybin.test_reports.test_catalog import (
    _transaction_total_report,  # pyright: ignore[reportPrivateUsage]  # shared synthetic report factory
)


@pytest.mark.parametrize(
    "runner", ALL_REPORTS, ids=lambda runner: spec_of(runner).report_id
)
def test_every_builtin_authored_action_crosses_strict_metadata_egress(
    reports_db: Database,
    runner: Runner,
) -> None:
    spec = spec_of(runner)
    query = runner(reports_db)
    execution = build_catalog_execution(
        spec,
        parameters={},
        sql=query.sql,
        records=[],
        columns=list(spec.classes),
        column_types=[],
        max_rows=10,
        actions=list(query.actions),
        period=query.period,
    )
    result = redact_catalog_execution(spec, execution)
    envelope = result.to_envelope()
    wire = envelope.to_dict()
    _, facts = _authorize_metadata(wire, envelope.metadata_disclosures)
    assert "metadata_disclosures" not in wire
    assert not envelope.actions or facts["actions"].matches(envelope.actions)


def test_missing_rate_dynamic_currency_and_masked_inspection_keep_source_classes(
    reports_db: Database,
) -> None:
    spec = spec_of(net_worth)
    query = net_worth(reports_db, interval="monthly")
    execution = build_catalog_execution(
        spec,
        parameters={"interval": "monthly"},
        sql=query.sql,
        records=[
            {
                "balance_date": date(2026, 1, 1),
                "home_currency_code": "EUR",
                "net_worth": 10,
            }
        ],
        columns=["balance_date", "home_currency_code", "net_worth"],
        column_types=["DATE", "VARCHAR", "DECIMAL"],
        max_rows=10,
        actions=list(query.actions),
        period=query.period,
    )
    service = MagicMock(spec=CurrencyService)
    service.resolve_rate.side_effect = RateUnavailableError(
        "Synthetic missing rate", code=error_codes.FX_RATE_UNAVAILABLE
    )
    service.explain_missing.return_value = MissingRate(
        "EUR", "USD", rate_targets_unset=True
    )
    execution = convert_execution(
        execution,
        to_currency="USD",
        service=service,
        today=date(2026, 1, 1),
        home_currency="EUR",
    )
    result = redact_catalog_execution(spec, execution)
    envelope = result.to_envelope()
    classes, facts = _authorize_metadata(
        envelope.to_dict(), envelope.metadata_disclosures
    )
    assert DataClass.CURRENCY in classes
    assert facts["summary.degraded_reason"].matches(result.degraded_reason)
    assert "EUR->USD is unfetched" in (result.degraded_reason or "")
    assert facts["actions"].matches(envelope.actions)


@pytest.mark.parametrize(
    "action",
    [
        "UNCLASSIFIED-SENTINEL",
        NextStep(reason="UNCLASSIFIED-SENTINEL", cli=("reports",), mcp="reports()"),
    ],
)
def test_untyped_extension_action_is_not_blessed_by_the_report_bridge(
    reports_db: Database,
    action: Any,
) -> None:
    spec = spec_of(net_worth)
    execution = build_catalog_execution(
        spec,
        parameters={},
        sql=None,
        records=[],
        columns=["currency_code"],
        column_types=["VARCHAR"],
        max_rows=10,
        actions=[action],
    )
    envelope = redact_catalog_execution(spec, execution).to_envelope()
    with pytest.raises(RemoteEgressDeniedError):
        _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)


def test_untyped_extension_diagnostic_is_not_blessed_by_known_report_identity(
    reports_db: Database,
) -> None:
    spec = spec_of(net_worth)
    execution = build_catalog_execution(
        spec,
        parameters={},
        sql=None,
        records=[],
        columns=["currency_code"],
        column_types=["VARCHAR"],
        max_rows=10,
    )
    execution = replace(execution, degraded_reason="UNCLASSIFIED-SENTINEL")
    envelope = redact_catalog_execution(spec, execution).to_envelope()
    with pytest.raises(RemoteEgressDeniedError):
        _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)


def test_masked_output_inspection_is_proven_without_revealing_the_source_value() -> (
    None
):
    spec = replace(
        spec_of(net_worth),
        classes={"account_number": DataClass.ACCOUNT_IDENTIFIER},
        columns=(
            OutputColumn(
                "account_number",
                "Synthetic source number.",
                DataClass.ACCOUNT_IDENTIFIER,
            ),
        ),
    )
    execution = build_catalog_execution(
        spec,
        parameters={},
        sql=None,
        records=[{"account_number": "synthetic-account-1234"}],
        columns=["account_number"],
        column_types=["VARCHAR"],
        max_rows=10,
    )
    result = redact_catalog_execution(spec, execution)
    envelope = result.to_envelope()
    _, facts = _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)
    assert result.records == [{"account_number": "****1234"}]
    assert "synthetic-account-1234" not in envelope.to_json()
    assert facts["actions"].matches(envelope.actions)
    assert "account_number is masked" in envelope.actions[0]


def test_real_pending_duplicate_caveat_proves_counts_actions_and_recovery(
    saved_db: Database,
) -> None:
    seed_pending_dedup_pair(saved_db)
    result = ReportCatalog((
        _transaction_total_report((FCT_TRANSACTIONS.full_name,)),
    )).execute(saved_db, report_id="core:summary", parameters={}, limit=100)
    envelope = result.to_envelope()
    classes, facts = _authorize_metadata(
        envelope.to_dict(), envelope.metadata_disclosures
    )
    assert DataClass.AGGREGATE in classes
    assert "1 undecided duplicate" in (result.degraded_reason or "")
    assert facts["summary.degraded_reason"].matches(result.degraded_reason)
    assert facts["actions"].matches(envelope.actions)
    assert facts["recovery_actions"].matches(envelope.recovery_actions)


async def test_mcp_reports_bridge_preserves_the_catalogs_exact_metadata_proofs(
    saved_db: Database,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed_pending_dedup_pair(saved_db)
    catalog = ReportCatalog((_transaction_total_report((FCT_TRANSACTIONS.full_name,)),))

    def database_context(**_: object) -> nullcontext[Database]:
        return nullcontext(saved_db)

    def selected_catalog(_: Database) -> ReportCatalog:
        return catalog

    monkeypatch.setattr("moneybin.mcp.tools.reports.get_database", database_context)
    monkeypatch.setattr(
        "moneybin.mcp.tools.reports.get_report_catalog", selected_catalog
    )
    envelope = await reports(report_id="core:summary")
    assert envelope.error is None
    _, facts = _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)
    assert "1 undecided duplicate" in (envelope.summary.degraded_reason or "")
    assert facts["recovery_actions"].matches(envelope.recovery_actions)
    assert "metadata_disclosures" not in envelope.to_json()
