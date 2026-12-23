"""Medium and High data reach a network AI app only under its own consent."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Annotated, Any, cast

import pytest
from fastmcp import Client, FastMCP
from fastmcp.tools import ToolResult

import moneybin.mcp.resources  # noqa: F401  # pyright: ignore[reportUnusedImport]  # registers on import
from moneybin import error_codes
from moneybin.database import get_database
from moneybin.errors import UserError
from moneybin.mcp import sharing_consent
from moneybin.mcp.decorator import mcp_tool
from moneybin.mcp.sharing_consent import VerifiedCaller
from moneybin.mcp.tools.privacy import privacy_coarse, privacy_consent_set_coarse
from moneybin.mcp.tools.reports import reports
from moneybin.mcp.tools.sql import sql_query, sql_schema
from moneybin.metrics.registry import MCP_SHARING_CONSENT_TOTAL
from moneybin.privacy.consent import ConsentMode
from moneybin.privacy.disclosure import (
    host_for_recipient_name,
    remote_host_for_recipient_name,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import ResponseEnvelope, build_envelope
from moneybin.services.consent_service import SHARING_CATEGORY, ConsentService
from moneybin.services.user_reports_service import UserReportsService

_CANARY = "CANARY COFFEE"
_AMOUNT = "-73.19"
_REQUIRED = error_codes.PRIVACY_SHARING_CONSENT_REQUIRED


@dataclass(frozen=True)
class _Amounts:
    amount: Annotated[str, DataClass.TXN_AMOUNT]


@dataclass(frozen=True)
class _Receipt:
    row_id: Annotated[str, DataClass.RECORD_ID]


def _connect(
    monkeypatch: pytest.MonkeyPatch,
    *,
    transport: str | None = "streamable-http",
    app: str | None = "claude-ai",
) -> None:
    """Make this call look like it came from ``app`` over ``transport``."""
    ctx = SimpleNamespace(transport=transport)
    caller = VerifiedCaller(app) if app is not None else None

    def request_context() -> SimpleNamespace:
        return ctx

    def verified_caller(_: object) -> VerifiedCaller | None:
        return caller

    def reported(_: object) -> str | None:
        return transport

    monkeypatch.setattr(sharing_consent, "_request_context", request_context)
    monkeypatch.setattr(sharing_consent, "_verified_caller", verified_caller)
    monkeypatch.setattr(sharing_consent, "_transport", reported)


@pytest.fixture(autouse=True)
def _network_app(  # pyright: ignore[reportUnusedFunction]  # pytest autouse fixture
    mcp_db: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: tmp_path / "log"
    )
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO core.fct_transactions
                (transaction_id, account_id, transaction_date, amount, description,
                 currency_code, source_type)
            VALUES ('T1', 'ACC001', '2026-04-10', ?, ?, 'USD', 'ofx')
            """,
            [_AMOUNT, _CANARY],
        )
    _connect(monkeypatch)


def _grant(app: str = "claude-ai") -> None:
    host = remote_host_for_recipient_name(app)
    assert host is not None
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host,
            approved_via="cli_prompt",
            actor="test",
            category=SHARING_CATEGORY,
        )


def _revoke(app: str = "claude-ai") -> None:
    with get_database(read_only=False) as db:
        ConsentService(db).revoke_host_consent(
            recipient_key=f"remote:{app}", actor="test", category=SHARING_CATEGORY
        )


def _call(tool: Callable[..., Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
    return json.loads(asyncio.run(tool(*args, **kwargs)).to_json())


def _code(body: dict[str, Any]) -> str | None:
    return body.get("error", {}).get("code")


def _events(tmp_path: Path) -> list[dict[str, Any]]:
    return [
        json.loads(line)
        for path in sorted((tmp_path / "log").glob("*.jsonl*"))
        for line in path.read_text().splitlines()
    ]


@mcp_tool(domain="test")
def _read_amounts() -> ResponseEnvelope[_Amounts]:
    return build_envelope(data=_Amounts(amount=_AMOUNT))


_QUERY = "SELECT amount, description FROM core.fct_transactions"


def test_a_query_without_consent_is_refused_with_the_way_to_allow_it() -> None:
    body = _call(sql_query, _QUERY)

    assert _code(body) == _REQUIRED
    assert (
        "moneybin privacy grant mcp-data-sharing --recipient claude-ai"
        in body["error"]["hint"]
    )
    assert body["summary"]["sensitivity"] == "low"
    assert body["data"] == []
    assert body["recovery_actions"][0]["tool"] == "privacy"
    assert _CANARY not in json.dumps(body) and "73.19" not in json.dumps(body)


def test_consent_opens_the_same_query() -> None:
    _grant()

    body = _call(sql_query, _QUERY)

    assert body["status"] == "ok"
    assert body["data"][0]["description"] == _CANARY


def test_consent_never_unmasks_an_account_number() -> None:
    _grant()

    body = _call(sql_query, "SELECT routing_number FROM core.dim_accounts")

    assert body["status"] == "ok"
    assert "111000025" not in json.dumps(body)


def test_consent_never_returns_an_account_number_as_a_column_name() -> None:
    _grant()

    body = _call(
        sql_query,
        "SELECT * FROM (PIVOT core.dim_accounts ON routing_number USING count(*))",
    )

    assert _code(body) == error_codes.SQL_INVALID_QUERY
    assert "111000025" not in json.dumps(body)


def test_consent_to_share_does_not_open_pdf_rows() -> None:
    with get_database(read_only=False) as db:
        db.execute("CREATE VIEW raw.pdf_holdings AS SELECT 'stored' AS note")
    _grant()

    body = _call(sql_query, "SELECT note FROM raw.pdf_holdings")

    assert _code(body) == error_codes.PRIVACY_PDF_CONSENT_REQUIRED


@pytest.mark.parametrize("transport", ["streamable-http", "sse", None, "carrier"])
def test_every_transport_but_stdio_is_gated(
    transport: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    _connect(monkeypatch, transport=transport)

    assert _code(_call(sql_query, _QUERY)) == _REQUIRED


def test_stdio_needs_no_consent(monkeypatch: pytest.MonkeyPatch) -> None:
    _connect(monkeypatch, transport="stdio", app=None)

    assert _call(sql_query, _QUERY)["data"][0]["description"] == _CANARY


def test_an_unverified_caller_is_refused_even_when_an_app_has_consent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _grant()
    _connect(monkeypatch, app=None)

    body = _call(sql_query, _QUERY)

    assert _code(body) == _REQUIRED
    # No command could help, so none is offered.
    assert "privacy grant" not in body["error"]["hint"]
    assert "recovery_actions" not in body


def test_no_caller_is_verified_before_authenticated_transport_ships(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.undo()
    ctx: Any = SimpleNamespace(
        transport="streamable-http",
        session=SimpleNamespace(
            client_params=SimpleNamespace(client_info=SimpleNamespace(name="claude-ai"))
        ),
    )

    assert sharing_consent._verified_caller(ctx) is None  # pyright: ignore[reportPrivateUsage]


def _grant_to_another_app() -> None:
    _grant("cursor")


def _grant_the_local_app() -> None:
    host = host_for_recipient_name("claude-ai")
    assert host is not None
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host,
            approved_via="cli_prompt",
            actor="test",
            category=SHARING_CATEGORY,
        )


def _grant_pdf_content_only() -> None:
    host = remote_host_for_recipient_name("claude-ai")
    assert host is not None
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host, approved_via="cli_prompt", actor="test"
        )


def _grant_a_backend() -> None:
    with get_database(read_only=False) as db:
        ConsentService(db).grant_consent(
            feature_category=SHARING_CATEGORY,
            backend="claude-ai",
            consent_mode=ConsentMode.PERSISTENT,
            actor="test",
        )


def _grant_then_revoke() -> None:
    _grant()
    _revoke()


def _grant_under_old_terms() -> None:
    _grant()
    with get_database(read_only=False) as db:
        db.execute("UPDATE app.ai_consent_grants SET terms_version = 'superseded'")


@pytest.mark.parametrize(
    "arrange",
    [
        _grant_to_another_app,
        _grant_the_local_app,
        _grant_pdf_content_only,
        _grant_a_backend,
        _grant_then_revoke,
        _grant_under_old_terms,
    ],
)
def test_no_other_grant_stands_in(arrange: Callable[[], None]) -> None:
    arrange()

    assert _code(_call(sql_query, _QUERY)) == _REQUIRED


def test_an_unreadable_ledger_refuses(monkeypatch: pytest.MonkeyPatch) -> None:
    _grant()

    def broken(*_: object, **__: object) -> None:
        raise RuntimeError("ledger unreadable")

    monkeypatch.setattr(ConsentService, "active_host_grant", broken)

    assert _code(_call(_read_amounts)) == _REQUIRED


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT count(*) FROM core.fct_transactions WHERE amount < 0",
        "SELECT count(*) FROM core.fct_transactions WHERE description LIKE 'C%'",
        "SELECT source_type FROM core.fct_transactions ORDER BY amount",
        "SELECT source_type FROM core.fct_transactions GROUP BY ALL HAVING sum(amount) < 0",
        "SELECT count(*) FROM core.dim_accounts WHERE routing_number LIKE '1%'",
    ],
)
def test_a_low_answer_about_guarded_columns_is_refused(sql: str) -> None:
    body = _call(sql_query, sql)

    assert _code(body) == _REQUIRED


@pytest.mark.parametrize(
    "sql",
    [
        "DESCRIBE SELECT * FROM (PIVOT core.fct_transactions ON description USING count(*))",
        "DESCRIBE (PIVOT core.fct_transactions ON description USING count(*))",
        "DESCRIBE SELECT description FROM core.fct_transactions",
    ],
)
def test_describing_a_query_returns_no_stored_value(sql: str) -> None:
    """A pivot names its columns after stored values, so DESCRIBE would list them."""
    body = _call(sql_query, sql)

    assert _code(body) == error_codes.SQL_INVALID_QUERY
    assert _CANARY not in repr(body)


def test_describing_a_table_needs_no_consent() -> None:
    body = _call(sql_query, "DESCRIBE core.fct_transactions")

    assert "description" in [row["column_name"] for row in body["data"]]


def test_a_query_over_low_columns_runs() -> None:
    body = _call(
        sql_query,
        "SELECT source_type, count(*) AS n FROM core.fct_transactions GROUP BY 1",
    )

    assert body["data"] == [{"source_type": "ofx", "n": 1}]


def test_a_saved_report_follows_the_same_rule() -> None:
    with get_database(read_only=False) as db:
        report_id = (
            UserReportsService(db)
            .create(
                name="spent",
                query_sql="SELECT count(*) AS n FROM core.fct_transactions WHERE amount < 0",
                actor="test",
            )
            .report_id
        )

    assert _code(_call(reports, report_id=report_id)) == _REQUIRED
    _grant()
    assert _call(reports, report_id=report_id)["status"] == "ok"


def test_the_schema_stays_readable() -> None:
    assert _call(sql_schema)["status"] == "ok"


def test_a_guarded_write_is_refused_before_it_runs() -> None:
    ran: list[bool] = []

    @mcp_tool(domain="test", read_only=False)
    def write_amounts() -> ResponseEnvelope[_Amounts]:
        ran.append(True)
        return build_envelope(data=_Amounts(amount=_AMOUNT))

    assert _code(_call(write_amounts)) == _REQUIRED
    assert ran == []


def test_a_low_write_runs_without_consent() -> None:
    @mcp_tool(domain="test", read_only=False)
    def write_receipt() -> ResponseEnvelope[_Receipt]:
        return build_envelope(data=_Receipt(row_id="r1"))

    assert _call(write_receipt)["data"] == {"row_id": "r1"}


def test_a_failed_low_call_keeps_its_code_and_withholds_its_text() -> None:
    @mcp_tool(domain="test", read_only=False)
    def failing() -> ResponseEnvelope[_Receipt]:
        raise UserError(
            f"No match for {_CANARY}",
            code=error_codes.MUTATION_NOT_FOUND,
            hint=_CANARY,
            details={"candidates": [_CANARY]},
        )

    body = _call(failing)

    assert _code(body) == error_codes.MUTATION_NOT_FOUND
    assert _CANARY not in json.dumps(body)
    _grant()
    assert _CANARY in json.dumps(_call(failing))


def test_consent_withdrawn_during_a_read_withholds_the_result() -> None:
    _grant()

    @mcp_tool(domain="test")
    def slow_read() -> ResponseEnvelope[_Amounts]:
        _revoke()
        return build_envelope(data=_Amounts(amount=_AMOUNT))

    body = _call(slow_read)

    assert _code(body) == _REQUIRED
    assert "73.19" not in json.dumps(body)


def test_consent_withdrawn_during_a_write_reports_it_finished() -> None:
    """An error would invite a retry of a write that already committed."""
    _grant()

    @mcp_tool(domain="test", read_only=False)
    def slow_write() -> ResponseEnvelope[_Amounts]:
        _revoke()
        return build_envelope(data=_Amounts(amount=_AMOUNT))

    body = _call(slow_write)

    assert body["status"] == "ok"
    assert body["data"]["result_withheld"] is True
    assert body["data"]["operation_id"]
    assert "73.19" not in json.dumps(body)


def test_a_network_app_cannot_grant_itself_consent() -> None:
    body = _call(
        privacy_consent_set_coarse,
        categories=[SHARING_CATEGORY],
        state="granted",
        backend="anthropic",
    )

    assert _code(body) == error_codes.PRIVACY_CONSENT_GRANT_NOT_ALLOWED
    with get_database(read_only=True) as db:
        assert ConsentService(db).list_grants(include_revoked=True) == []


def test_status_stays_readable_so_the_person_can_be_told() -> None:
    assert _call(privacy_coarse)["status"] == "ok"


def test_the_privacy_log_records_each_decision(tmp_path: Path) -> None:
    before = MCP_SHARING_CONSENT_TOTAL.labels(decision="refused")._value.get()  # pyright: ignore[reportPrivateUsage]
    _call(_read_amounts)
    _grant()
    _call(_read_amounts)
    _call(privacy_coarse)

    calls = [e for e in _events(tmp_path) if e["action"] == "tool_call"]

    assert [c["sharing_decision"] for c in calls] == [
        "refused",
        "allowed",
        "not_required",
    ]
    assert {c["recipient_key"] for c in calls} == {"remote:claude-ai"}
    assert calls[0]["sharing_grant_id"] is None
    assert calls[1]["sharing_grant_id"]
    after = MCP_SHARING_CONSENT_TOTAL.labels(decision="refused")._value.get()  # pyright: ignore[reportPrivateUsage]
    assert after == before + 1


def test_an_ungated_call_logs_no_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _connect(monkeypatch, transport="stdio")
    _call(_read_amounts)

    assert "sharing_decision" not in _events(tmp_path)[-1]


# Writes whose response is Low, so they run without consent. Adding a tool here
# is a decision: its response, prompts and success text must hold no Medium data.
_LOW_TOOLS = {
    "accounts_links_run",
    "import_revert",
    "investments_record",
    "investments_securities_set",
    "privacy",
    "privacy_consent_set",
    "profile",
    "profile_set",
    "system_audit_undo",
    "taxonomy_set",
    "transactions_annotate",
    "transactions_categorize_commit",
    "transactions_categorize_rules_set",
    "transactions_categorize_run",
    "transactions_create",
}
# Reads whose tier depends on the call, judged when they answer.
_JUDGED_PER_CALL = {
    "accounts",
    "accounts_balances",
    "gsheet",
    "import_status",
    "investments",
    "reports",
    "reviews",
    "sql_query",
    "sql_schema",
    "system_audit",
    "taxonomy",
}


@pytest.fixture()
def registered() -> FastMCP:
    from moneybin.mcp.server import mcp, register_core_tools

    if not asyncio.run(mcp.list_tools()):
        register_core_tools()
    return mcp


async def test_every_other_registered_tool_is_refused_before_it_runs(
    registered: FastMCP,
) -> None:
    tools = {tool.name: tool for tool in await registered.list_tools()}
    assert _LOW_TOOLS | _JUDGED_PER_CALL <= tools.keys()

    for name in tools.keys() - _LOW_TOOLS - _JUDGED_PER_CALL:
        # Called without its arguments: reaching the body would fail to bind.
        result: ToolResult = await cast(Any, tools[name]).fn()
        assert result.structured_content is not None
        assert result.structured_content["error"]["code"] == _REQUIRED, name


async def test_default_reads_over_a_client_leak_nothing(registered: FastMCP) -> None:
    async with Client(registered) as client:
        for name in sorted(_JUDGED_PER_CALL - {"sql_query"}):
            result = await client.call_tool(name, {}, raise_on_error=False)
            wire = json.dumps(result.structured_content)
            assert _CANARY not in wire and "73.19" not in wire, name
            assert result.structured_content is not None
            assert result.structured_content["summary"]["sensitivity"] == "low", name


async def test_resources_and_prompts_hold_no_rows(registered: FastMCP) -> None:
    """They bypass the tool gate, so a new one needs its own decision."""
    async with Client(registered) as client:
        assert {str(r.uri) for r in await client.list_resources()} == {
            "moneybin://schema"
        }
        assert await client.list_resource_templates() == []
        body = await client.read_resource("moneybin://schema")
    assert _CANARY not in str(body) and "73.19" not in str(body)


async def test_a_real_http_connection_is_gated(
    registered: FastMCP, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing about the request is stubbed here: the transport is FastMCP's own."""
    from fastmcp.utilities.tests import run_server_async

    monkeypatch.undo()
    # The gate refuses before any tool body or database open.
    async with run_server_async(registered) as url, Client(url) as client:
        result = await client.call_tool("transactions", {}, raise_on_error=False)

    assert result.structured_content is not None
    assert result.structured_content["error"]["code"] == _REQUIRED
