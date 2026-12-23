# tests/moneybin/test_mcp/test_envelope.py
"""Tests for the MCP response envelope."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from types import MappingProxyType

import pytest

from moneybin import error_codes
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.protocol.envelope import (
    DetailLevel,
    ResponseEnvelope,
    SummaryMeta,
    build_envelope,
)
from moneybin.reports._framework.contract import ReportSemantics
from moneybin.reports._framework.execute import CatalogReportResult


class TestDetailLevel:
    """Tests for the DetailLevel enum."""

    @pytest.mark.unit
    def test_values(self) -> None:
        assert DetailLevel.SUMMARY == "summary"
        assert DetailLevel.STANDARD == "standard"
        assert DetailLevel.FULL == "full"

    @pytest.mark.unit
    def test_from_string(self) -> None:
        assert DetailLevel("summary") == DetailLevel.SUMMARY
        assert DetailLevel("standard") == DetailLevel.STANDARD
        assert DetailLevel("full") == DetailLevel.FULL

    @pytest.mark.unit
    def test_invalid_raises(self) -> None:
        with pytest.raises(ValueError):
            DetailLevel("verbose")


class TestSummaryMeta:
    """Tests for the SummaryMeta dataclass."""

    @pytest.mark.unit
    def test_defaults(self) -> None:
        meta = SummaryMeta(total_count=10, returned_count=10)
        assert meta.has_more is False
        assert meta.sensitivity == "low"
        # A summary nobody told a currency does not have one. The former "USD"
        # default is what labelled every non-USD profile's money in dollars.
        assert meta.display_currency is None
        assert meta.degraded is False
        assert meta.degraded_reason is None
        assert meta.period is None

    @pytest.mark.unit
    def test_has_more_when_truncated(self) -> None:
        meta = SummaryMeta(total_count=100, returned_count=50, has_more=True)
        assert meta.has_more is True


class TestResponseEnvelope:
    """Tests for the ResponseEnvelope dataclass."""

    @pytest.mark.unit
    def test_to_dict_structure(self) -> None:
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=3, returned_count=3),
            data=[{"period": "2026-04", "income": 5200.00}],
            actions=["Use reports_spending_by_category for breakdown"],
            classes_returned=["AMOUNT"],
        )
        d = envelope.to_dict()
        assert set(d.keys()) == {"status", "summary", "data", "actions"}
        assert "classes_returned" not in d
        assert d["status"] == "ok"
        assert list(d.keys())[0] == "status"
        assert d["summary"]["total_count"] == 3
        assert d["summary"]["returned_count"] == 3
        assert d["summary"]["has_more"] is False
        assert d["summary"]["sensitivity"] == "low"
        assert len(d["data"]) == 1
        assert len(d["actions"]) == 1

    @pytest.mark.unit
    def test_to_json_serializes(self) -> None:
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=1, returned_count=1),
            data=[{"amount": Decimal("42.50")}],
        )
        text = envelope.to_json()
        parsed = json.loads(text)
        assert parsed["summary"]["total_count"] == 1
        # Money values are emitted as JSON numbers, not quoted strings —
        # see `_DecimalEncoder` docstring for the wire contract.
        assert parsed["data"][0]["amount"] == 42.5
        assert isinstance(parsed["data"][0]["amount"], float)

    @pytest.mark.unit
    def test_catalog_result_with_frozen_metadata_serializes_canonically(self) -> None:
        result = CatalogReportResult(
            report_id="core:net_worth",
            parameters=MappingProxyType({
                "account_map": MappingProxyType({
                    "entry_count": 1,
                    "redacted": True,
                }),
                "groupings": ("asset", "liability"),
            }),
            semantics=ReportSemantics(
                unit="currency",
                currency="summary.display_currency",
                sign="signed position",
                kind="position",
                valuation_basis="resolved daily position",
                fx_basis="no conversion",
                time_basis="point in time",
                denominator=None,
                comparison_window=None,
                exclusions=(),
                provenance=("reports.net_worth",),
            ),
            provenance=("reports.net_worth",),
            records=[
                {
                    "balance_date": date(2026, 7, 1),
                    "net_worth": Decimal("1234.56000000"),
                }
            ],
            columns=["balance_date", "net_worth"],
            output_classes={
                "balance_date": DataClass.TXN_DATE,
                "net_worth": DataClass.BALANCE,
            },
            tier=Tier.HIGH,
            total_count=1,
            truncated=False,
        )
        envelope = build_envelope(data=result, sensitivity="high")

        as_dict = envelope.to_dict()

        assert as_dict["data"]["parameters"] == {
            "account_map": {"entry_count": 1, "redacted": True},
            "groupings": ["asset", "liability"],
        }
        assert "classes_returned" not in as_dict["data"]
        assert as_dict["data"]["records"][0]["net_worth"] == Decimal("1234.56000000")
        assert as_dict["data"]["records"][0]["balance_date"] == "2026-07-01"

        normalized = json.loads(envelope.to_json())
        assert normalized["data"]["parameters"] == {
            "account_map": {"entry_count": 1, "redacted": True},
            "groupings": ["asset", "liability"],
        }
        assert normalized["data"]["records"] == [
            {
                "balance_date": "2026-07-01",
                "net_worth": 1234.56,
            }
        ]
        assert isinstance(normalized["data"]["records"][0]["net_worth"], float)

    @pytest.mark.unit
    def test_empty_actions_default(self) -> None:
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0),
            data=[],
        )
        assert envelope.actions == []

    @pytest.mark.unit
    def test_to_dict_status_ok_when_no_error(self) -> None:
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=1, returned_count=1),
            data=[{"id": "abc"}],
        )
        assert envelope.to_dict()["status"] == "ok"

    @pytest.mark.unit
    def test_to_dict_status_error_when_error_set(self) -> None:
        from moneybin.errors import ErrorDetail

        err = ErrorDetail(message="DB locked", code=error_codes.INFRA_DATABASE_LOCKED)
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0),
            data=[],
            error=err,
        )
        d = envelope.to_dict()
        assert d["status"] == "error"
        assert d["error"]["code"] == error_codes.INFRA_DATABASE_LOCKED

    @pytest.mark.unit
    def test_status_has_only_two_values(self) -> None:
        """No caller may declare a third outcome; `error` alone decides."""
        from typing import get_args, get_type_hints

        # `ResponseEnvelope[T]` is a PEP 695 generic, so `T` is in neither the
        # module globals nor the class dict. `get_type_hints` only started
        # consulting `__type_params__` itself in 3.12.4, and this package
        # supports >=3.12 — so hand it the params or `data: T` raises NameError
        # on a supported interpreter (CI runs 3.12.3).
        type_params = {p.__name__: p for p in ResponseEnvelope.__type_params__}
        hints = get_type_hints(ResponseEnvelope, localns=type_params)
        assert set(get_args(hints["status"])) == {
            "ok",
            "error",
        }

    @pytest.mark.unit
    def test_a_declared_status_never_survives_construction(self) -> None:
        """`status` is derived, so passing one cannot desync it from `error`."""
        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0),
            data={"conflicts": 1},
            status="error",
        )
        assert envelope.status == "ok"
        assert envelope.error is None
        assert envelope.to_dict()["status"] == "ok"

    @pytest.mark.unit
    def test_build_envelope_defaults_to_ok(self) -> None:
        assert build_envelope(data={"n": 1}).status == "ok"

    @pytest.mark.unit
    def test_rules_set_counts_every_declared_target_state(self) -> None:
        """`results` is the payload's only list, so it is the returned set.

        Not an auxiliary-field test: this payload used to carry a second
        `conflicts` list, and the counter reported `returned_count=1` for a
        batch that declared N target states until that list was declared
        auxiliary. The refusal is an error now and the list is gone, so what
        survives here is the count contract itself.
        """
        from moneybin.privacy.payloads.categorize import (
            CategorizationRulesSetPayload,
            CategorizationRuleStateResult,
        )

        payload = CategorizationRulesSetPayload(
            results=[
                CategorizationRuleStateResult(
                    rule_id=f"rule_{n:012d}", state="present", changed=True
                )
                for n in range(5)
            ],
            operation_id="op_111122223333",
        )

        assert build_envelope(data=payload).summary.returned_count == 5

    @pytest.mark.unit
    def test_rules_create_counts_rule_ids_not_its_conflict_diagnostics(self) -> None:
        """Same root cause with three lists: `rule_ids` is the written set."""
        from moneybin.privacy.payloads.categorize import RulesCreatePayload

        payload = RulesCreatePayload(
            created=3,
            existing=0,
            skipped=0,
            rule_ids=["rule_111122223333", "rule_444455556666", "rule_777788889999"],
            error_details=[],
        )

        assert build_envelope(data=payload).summary.returned_count == 3

    @pytest.mark.unit
    def test_to_json_includes_status(self) -> None:
        import json

        envelope = ResponseEnvelope(
            summary=SummaryMeta(total_count=0, returned_count=0),
            data=[],
        )
        parsed = json.loads(envelope.to_json())
        assert parsed["status"] == "ok"

    @pytest.mark.unit
    def test_degraded_envelope(self) -> None:
        envelope = ResponseEnvelope(
            summary=SummaryMeta(
                total_count=247,
                returned_count=5,
                sensitivity="low",
                degraded=True,
                degraded_reason="Transaction-level data requires data-sharing consent",
            ),
            data=[{"category": "Groceries", "total": 1245.67}],
            actions=[
                "Run 'moneybin privacy grant mcp-data-sharing' to enable full details"
            ],
        )
        d = envelope.to_dict()
        assert d["summary"]["degraded"] is True
        assert "consent" in d["summary"]["degraded_reason"]


class TestBuildEnvelope:
    """Tests for the build_envelope helper."""

    @pytest.mark.unit
    def test_build_from_list(self) -> None:
        rows = [{"a": 1}, {"a": 2}, {"a": 3}]
        envelope = build_envelope(
            data=rows,
            sensitivity="low",
        )
        assert envelope.summary.total_count == 3
        assert envelope.summary.returned_count == 3
        assert envelope.summary.has_more is False

    @pytest.mark.unit
    def test_build_with_truncation(self) -> None:
        rows = [{"a": i} for i in range(50)]
        envelope = build_envelope(
            data=rows,
            sensitivity="medium",
            total_count=200,
        )
        assert envelope.summary.total_count == 200
        assert envelope.summary.returned_count == 50
        assert envelope.summary.has_more is True

    @pytest.mark.unit
    def test_explicit_returned_count_without_total_derives_total(self) -> None:
        envelope = build_envelope(data={"rows": [1, 2]}, returned_count=2)

        assert envelope.summary.returned_count == 2
        assert envelope.summary.total_count == 2
        assert envelope.summary.has_more is False

    @pytest.mark.unit
    def test_negative_explicit_returned_count_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="returned_count must be non-negative"):
            build_envelope(data=[], returned_count=-1)

    @pytest.mark.unit
    def test_explicit_returned_count_cannot_exceed_total(self) -> None:
        with pytest.raises(
            ValueError,
            match="total_count must be greater than or equal to returned_count",
        ):
            build_envelope(data=[], returned_count=2, total_count=1)

    @pytest.mark.unit
    def test_build_with_period(self) -> None:
        envelope = build_envelope(
            data=[],
            sensitivity="low",
            period="2026-01 to 2026-04",
        )
        assert envelope.summary.period == "2026-01 to 2026-04"

    @pytest.mark.unit
    def test_build_with_actions(self) -> None:
        envelope = build_envelope(
            data=[],
            sensitivity="low",
            actions=["Try reports_spending_by_category"],
        )
        assert envelope.actions == ["Try reports_spending_by_category"]

    @pytest.mark.unit
    def test_build_write_result(self) -> None:
        """Write tools return a dict, not a list."""
        result = {"applied": 48, "skipped": 0, "errors": 2}
        envelope = build_envelope(
            data=result,
            sensitivity="medium",
            total_count=50,
        )
        assert envelope.summary.total_count == 50
        assert envelope.data == result

    @pytest.mark.unit
    def test_build_threads_recovery_actions(self) -> None:
        """Success-path envelopes can carry structured recovery actions."""
        from moneybin.errors import RecoveryAction

        ra = RecoveryAction(
            tool="refresh_run",
            arguments={"steps": ["match"]},
            rationale="retry the match step",
            confidence="suggested",
            idempotent=True,
        )
        envelope = build_envelope(
            data={"ok": True}, sensitivity="low", recovery_actions=[ra]
        )
        assert envelope.recovery_actions == [ra]
        assert envelope.to_dict()["recovery_actions"][0]["tool"] == "refresh_run"


@pytest.mark.unit
def test_user_error_carries_structured_details() -> None:
    from moneybin.errors import UserError

    err = UserError(
        "Tool exceeded 30.0s cap",
        code=error_codes.INFRA_TIMED_OUT,
        hint=None,
        details={"tool": "import_inbox_sync", "elapsed_s": 30.1, "timeout_s": 30.0},
    )
    d = err.to_dict()
    assert d["code"] == error_codes.INFRA_TIMED_OUT
    assert d["details"]["tool"] == "import_inbox_sync"
    assert d["details"]["timeout_s"] == 30.0


@pytest.mark.unit
def test_transaction_curation_fields_in_to_dict() -> None:
    """Transaction.to_dict() includes curation fields when set."""
    from moneybin.services.transaction_service import Transaction

    t = Transaction(
        transaction_id="T1",
        account_id="A1",
        transaction_date="2026-04-10",
        amount=Decimal("-50.00"),
        description="Coffee Shop",
        memo=None,
        source_type="ofx",
        category="Food & Drink",
        subcategory=None,
        notes=[
            {
                "note_id": "N1",
                "text": "my note",
                "author": "user",
                "created_at": "2026-04-10T00:00:00",
            }
        ],
        tags=["personal", "recurring"],
        splits=None,
    )
    d = t.to_dict()
    assert d["notes"] == [
        {
            "note_id": "N1",
            "text": "my note",
            "author": "user",
            "created_at": "2026-04-10T00:00:00",
        }
    ]
    assert d["tags"] == ["personal", "recurring"]
    assert "splits" not in d


@pytest.mark.unit
def test_transaction_curation_fields_absent_when_none() -> None:
    """Transaction.to_dict() omits curation fields when None."""
    from moneybin.services.transaction_service import Transaction

    t = Transaction(
        transaction_id="T1",
        account_id="A1",
        transaction_date="2026-04-10",
        amount=Decimal("-50.00"),
        description="Coffee Shop",
        memo=None,
        source_type="ofx",
        category=None,
        subcategory=None,
    )
    d = t.to_dict()
    assert "notes" not in d
    assert "tags" not in d
    assert "splits" not in d


@pytest.mark.unit
def test_response_envelope_next_cursor_in_to_dict() -> None:
    """build_envelope sets next_cursor and has_more when next_cursor is provided."""
    from moneybin.protocol.envelope import build_envelope

    envelope = build_envelope(data=[], sensitivity="low", next_cursor="dGVzdA==")
    assert envelope.next_cursor == "dGVzdA=="
    assert envelope.summary.has_more is True
    d = envelope.to_dict()
    assert d["next_cursor"] == "dGVzdA=="
    assert d["summary"]["has_more"] is True


@pytest.mark.unit
def test_response_envelope_next_cursor_absent_when_none() -> None:
    """ResponseEnvelope.to_dict() omits next_cursor when None."""
    from moneybin.protocol.envelope import build_envelope

    envelope = build_envelope(data=[], sensitivity="low")
    d = envelope.to_dict()
    assert "next_cursor" not in d


@pytest.mark.unit
def test_payload_encoder_does_not_chain_mock_model_dump() -> None:
    """``PayloadEncoder.default`` must not recurse into ``MagicMock.model_dump``.

    Regression test for a memory leak introduced by Phase 5 batch 3a
    (``391f80b``). Both ``PayloadEncoder.default`` and
    ``ResponseEnvelope.to_dict`` used to duck-type-detect Pydantic models
    via ``hasattr(o, "model_dump") and callable(o.model_dump)``. A
    ``MagicMock`` auto-generates ``model_dump`` (non-dunder), so the check
    passed for any mock; calling ``mock.model_dump()`` returned **another**
    ``MagicMock``. ``json.dumps`` then called ``default`` on the new mock,
    which returned yet another, etc. The chain bottoms out only when
    CPython's recursion limit fires (~1000 frames) — but on the way it
    allocates ~8 GiB of transient ``MagicMock`` instances and ~2 s of
    runtime per ``to_json`` call. A pytest session that drives a CLI
    command with a mocked service return blows out the host's RAM.

    With the encoder gated on ``isinstance(BaseModel)`` instead of a duck
    check, ``default`` of a ``MagicMock`` falls through to ``str(o)`` in a
    single pass.
    """
    from unittest.mock import MagicMock

    from moneybin.protocol.envelope import PayloadEncoder

    encoder = PayloadEncoder()
    result = encoder.default(MagicMock())

    # Fixed: encoder returns str(mock) via the TypeError-fallback branch.
    # Buggy: encoder returns mock.model_dump() — another MagicMock.
    assert isinstance(result, str), (
        f"PayloadEncoder.default returned {type(result).__name__} on a "
        "MagicMock payload; the model_dump duck-type check has regressed "
        "and will cause unbounded mock chaining inside json.dumps"
    )


@pytest.mark.unit
def test_response_envelope_to_dict_does_not_chain_mock_model_dump() -> None:
    """``ResponseEnvelope.to_dict`` must not call ``MagicMock.model_dump``.

    Companion regression test to ``test_payload_encoder_does_not_chain_mock_model_dump``.
    ``to_dict`` had the same duck-type Pydantic check as the encoder; both
    must use ``isinstance(BaseModel)``.
    """
    from unittest.mock import MagicMock

    from moneybin.protocol.envelope import build_envelope

    envelope = build_envelope(data=MagicMock(), sensitivity="low")
    d = envelope.to_dict()

    # Fixed: data passes through unchanged (the bare MagicMock).
    # Buggy: data is mock.model_dump() — a different MagicMock that
    # represents the call chain.
    data = d["data"]
    assert isinstance(data, MagicMock), (
        f"to_dict produced data of type {type(data).__name__}; expected the original "
        "MagicMock to pass through unchanged"
    )
    # Verify we got the original mock back, not a chained `mock.model_dump()` result.
    # The chained variant's repr includes 'model_dump' in its mock name.
    assert "model_dump" not in repr(data), (
        f"to_dict drilled into mock.model_dump(); repr={data!r}"
    )


@pytest.mark.parametrize(
    "instant,expected",
    [
        ("2026-10-01T09:00:00-04:00", "2026-10-01T13:00:00.000000Z"),
        ("2026-10-01T15:00:00.1+02:00", "2026-10-01T13:00:00.100000Z"),
    ],
)
def test_utc_output_matches_dict_json_and_exports(instant: str, expected: str) -> None:
    """Typed datetimes normalize before dates without rewriting arbitrary text."""
    from datetime import datetime

    from moneybin.exports.renderers import normalize_tabular_cell

    value = datetime.fromisoformat(instant)
    envelope = build_envelope(
        data={
            "nested": [
                {
                    "at": value,
                    "day": date(2026, 10, 1),
                    "amount": Decimal("12.30"),
                    "text": instant,
                }
            ]
        }
    )
    row = envelope.to_dict()["data"]["nested"][0]
    assert row == {
        "at": expected,
        "day": "2026-10-01",
        "amount": Decimal("12.30"),
        "text": instant,
    }
    encoded = json.loads(envelope.to_json())["data"]["nested"][0]
    assert encoded == {
        "at": expected,
        "day": "2026-10-01",
        "amount": 12.3,
        "text": instant,
    }
    assert normalize_tabular_cell(value) == expected


@pytest.mark.integration
async def test_utc_audit_import_rows_share_public_wire_contract(mcp_db: object) -> None:
    """Real warehouse rows reach public dict and JSON with identical UTC strings."""
    from moneybin.database import get_database
    from moneybin.mcp.tools.import_tools import import_status_coarse
    from moneybin.mcp.tools.system import system_audit_coarse
    from moneybin.repositories.import_log_repo import ImportLogRepo
    from moneybin.services.audit_service import AuditService

    source_stamp = "2026-10-01T09:00:00.1-04:00"
    expected = "2026-10-01T13:00:00.100000Z"
    with get_database(read_only=False) as db:
        event = AuditService(db).record_audit_event(
            action="note.add",
            target=("app", "transaction_notes", "synthetic"),
            before={"source_stamp": source_stamp},
            after={"business_date": "2026-10-01"},
            actor="mcp",
        )
        db.execute(
            "UPDATE app.audit_log SET occurred_at = CAST(? AS TIMESTAMPTZ) "
            "WHERE audit_id = ?",
            [source_stamp, event.audit_id],
        )
        repo = ImportLogRepo(db)
        import_id = repo.begin_import(
            source_file="synthetic.csv",
            source_type="csv",
            source_origin="synthetic",
            account_names=[],
        )
        repo.finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        db.execute(
            "UPDATE app.import_log SET started_at = CAST(? AS TIMESTAMPTZ), "
            "completed_at = CAST(? AS TIMESTAMPTZ) WHERE import_id = ?",
            [source_stamp, source_stamp, import_id],
        )
        stored = AuditService(db).chain_for(event.audit_id)[0]
        assert stored.before_value == {"source_stamp": source_stamp}
        assert stored.after_value == {"business_date": "2026-10-01"}

    audit = await system_audit_coarse(view="detail", audit_id=event.audit_id)
    imports = await import_status_coarse(sections=["imports"])
    assert audit.error is None
    assert imports.error is None
    for payload in (audit.to_dict(), json.loads(audit.to_json())):
        assert payload["data"]["events"][0]["occurred_at"] == expected
    for payload in (imports.to_dict(), json.loads(imports.to_json())):
        row = payload["data"]["sections"][0]["records"][0]
        assert row["import_id"] == import_id
        assert row["started_at"] == expected
        assert row["completed_at"] == expected
        assert row["rows_imported"] == 1
