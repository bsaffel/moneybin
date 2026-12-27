"""Rows stored from a PDF reach the AI host only under a remembered consent."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from moneybin import error_codes
from moneybin.database import get_database
from moneybin.mcp.resources import resource_schema
from moneybin.mcp.tools.reports import reports
from moneybin.mcp.tools.sql import sql_query, sql_schema
from moneybin.privacy.disclosure import host_from_client_info
from moneybin.privacy.sql_query import allow_pdf_rows, execute_sql_query
from moneybin.services.consent_service import ConsentService
from moneybin.services.user_reports_service import UserReportsService
from tests.moneybin.pdf_disclosure_helpers import mcp_host_ctx, use_mcp_host

_PDF_SQL = "SELECT note FROM raw.pdf_holdings"
_STORED = "acct 987654321"


@pytest.fixture(autouse=True)
def _host(mcp_db: object, monkeypatch: pytest.MonkeyPatch) -> None:
    """A recognized AI app over stdio, and one table of rows from a PDF."""
    use_mcp_host(monkeypatch, mcp_host_ctx())
    with get_database(read_only=False) as db:
        db.execute(
            f"CREATE VIEW raw.pdf_holdings AS SELECT '{_STORED}' AS note"  # test literal
        )


def _grant() -> None:
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=host_from_client_info("claude-ai", "1.0.0", transport="stdio"),
            approved_via="cli_prompt",
            actor="test",
        )


def _query(sql: str = _PDF_SQL) -> dict[str, Any]:
    return json.loads(asyncio.run(sql_query(sql)).to_json())


def _save_report(query_sql: str = _PDF_SQL) -> str:
    with get_database(read_only=False) as db:
        return (
            UserReportsService(db)
            .create(name="holdings", query_sql=query_sql, actor="test")
            .report_id
        )


def _run_report(report_id: str) -> dict[str, Any]:
    return json.loads(asyncio.run(reports(report_id=report_id)).to_json())


def test_sql_query_refuses_pdf_rows_and_names_the_grant() -> None:
    body = _query()

    assert body["status"] == "error"
    assert body["error"]["code"] == error_codes.PRIVACY_PDF_CONSENT_REQUIRED
    assert (
        "moneybin privacy grant smart-import-parsing --recipient claude-ai"
        in body["error"]["hint"]
    )
    assert body["recovery_actions"][0]["tool"] == "privacy"
    assert _STORED not in json.dumps(body)


def test_sql_query_refuses_statement_balances_without_consent() -> None:
    body = _query("SELECT balance FROM raw.pdf_balances")

    assert body["error"]["code"] == error_codes.PRIVACY_PDF_CONSENT_REQUIRED


def test_sql_query_returns_pdf_rows_as_stored_under_consent() -> None:
    _grant()

    assert _query()["data"] == [{"note": _STORED}]


def test_a_revoked_consent_closes_the_rows_again() -> None:
    _grant()
    with get_database(read_only=False) as db:
        ConsentService(db).revoke_host_consent(
            recipient_key="local:claude-ai", actor="test"
        )

    assert _query()["error"]["code"] == error_codes.PRIVACY_PDF_CONSENT_REQUIRED


@pytest.mark.parametrize(
    "ctx", [{"name": None}, {"name": "some-unknown-app"}, {"transport": "http"}]
)
def test_consent_for_one_app_does_not_open_the_rows_to_another(
    ctx: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _grant()
    use_mcp_host(monkeypatch, mcp_host_ctx(**ctx))

    body = _query()

    assert body["error"]["code"] == error_codes.PRIVACY_PDF_CONSENT_REQUIRED
    assert _STORED not in json.dumps(body)


def test_sheet_rows_need_no_consent() -> None:
    with get_database(read_only=False) as db:
        db.execute("CREATE VIEW raw.gsheet_budget AS SELECT 'acct 987654321' AS note")

    assert _query("SELECT note FROM raw.gsheet_budget")["data"] == [{"note": _STORED}]


@pytest.mark.parametrize(
    ("query_sql", "expected"),
    [
        (_PDF_SQL, _STORED),
        # Names no column, so only the table itself says where the rows are from.
        ("SELECT count(*) AS n FROM raw.pdf_holdings", '"n": 1'),
    ],
)
def test_a_saved_report_over_pdf_rows_needs_the_same_consent(
    query_sql: str, expected: str
) -> None:
    report_id = _save_report(query_sql)

    refused = _run_report(report_id)
    assert refused["error"]["code"] == error_codes.PRIVACY_PDF_CONSENT_REQUIRED
    assert expected not in json.dumps(refused)

    _grant()
    assert expected in json.dumps(_run_report(report_id)["data"])


_LAYOUT_SQL = "SELECT name, layout_fingerprint, extraction_recipe FROM app.pdf_formats"
_FINGERPRINT = '{"headers": ["Account 987654321"]}'
_RECIPE = '{"start_anchor": "Account 987654321 activity"}'


def _save_layout() -> None:
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.pdf_formats
                (name, institution_name, document_kind, layout_fingerprint,
                 front_end, extraction_recipe, routing, number_format, source)
            VALUES ('example_format', 'Example Bank', 'statement', ?,
                    'pdfplumber', ?, 'transactions', 'us', 'detected')
            """,
            [_FINGERPRINT, _RECIPE],
        )


def test_saved_layout_text_is_masked_without_consent() -> None:
    _save_layout()

    body = _query(_LAYOUT_SQL)

    [row] = body["data"]
    assert row["name"] == "example_format"
    assert row["layout_fingerprint"].startswith("*****~")
    assert row["extraction_recipe"].startswith("*****~")
    assert body["summary"]["sensitivity"] == "critical"


def test_saved_layout_text_is_returned_as_stored_under_consent() -> None:
    _save_layout()
    _grant()

    body = _query(_LAYOUT_SQL)

    assert body["data"] == [
        {
            "name": "example_format",
            "layout_fingerprint": _FINGERPRINT,
            "extraction_recipe": _RECIPE,
        }
    ]
    assert body["summary"]["sensitivity"] == "medium"


def test_the_cli_reads_saved_layout_text() -> None:
    _save_layout()

    with get_database(read_only=True) as db:
        result = execute_sql_query(
            db, _LAYOUT_SQL, max_rows=10, pdf_row_gate=allow_pdf_rows
        )

    assert result.records[0]["extraction_recipe"] == _RECIPE


def test_consent_does_not_unmask_an_account_number_beside_layout_text() -> None:
    _save_layout()
    _grant()
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.account_links
                (link_id, account_id, ref_kind, ref_value, source_type,
                 source_origin, status, decided_by, decided_at)
            VALUES ('l1', 'a1', 'full_number', '123456789012', 'csv', 'example',
                    'accepted', 'user', now())
            """
        )

    body = _query(
        "SELECT ref_value || extraction_recipe::VARCHAR AS mixed "
        "FROM app.account_links, app.pdf_formats WHERE account_id = 'a1'"
    )

    assert body["data"]
    assert "123456789012" not in str(body["data"])


_HEADER = "Smith Family Holdings"


def _pdf_listings() -> dict[str, str]:
    """Every catalog path that lists a PDF view, as the text the AI app gets."""
    return {
        "show": json.dumps(_query("SHOW ALL TABLES")),
        "schema_table": asyncio.run(sql_schema(table="raw.pdf_statement")).to_json(),
        "schema_full": asyncio.run(sql_schema(table="*")).to_json(),
        "resource": resource_schema(),
        "report_catalog": asyncio.run(reports()).to_json(),
    }


def test_pdf_column_names_need_the_same_consent_in_every_listing() -> None:
    """A PDF view's column names are the document's own table headers."""
    with get_database(read_only=False) as db:
        db.execute(f'CREATE VIEW raw.pdf_statement AS SELECT 1 AS "{_HEADER}"')
        db.execute(
            """
            INSERT INTO app.import_log
                (import_id, source_file, source_type, source_origin,
                 account_names, status)
            VALUES ('imp1', 'doc.pdf', 'pdf', 'statement', '[]', 'complete')
            """
        )

    _save_report("SELECT * FROM raw.pdf_statement")

    for path, text in _pdf_listings().items():
        assert "pdf_statement" in text, path
        assert _HEADER not in text, path

    _grant()
    for path, text in _pdf_listings().items():
        assert _HEADER in text, path


def test_show_all_tables_keeps_the_columns_of_other_tables() -> None:
    rows = _query("SHOW ALL TABLES")["data"]

    listed = {f"{r['schema']}.{r['name']}": r["column_names"] for r in rows}
    assert listed["raw.pdf_holdings"] == []
    assert "transaction_id" in listed["core.fct_transactions"]


@pytest.mark.parametrize(
    "breakage",
    [
        "DROP VIEW raw.pdf_statement",
        "UPDATE app.user_reports SET query_sql = 'SELECT * FROM raw.pdf_statement WHERE'",
    ],
    ids=["view-dropped", "sql-unparseable"],
)
def test_a_broken_report_over_pdf_rows_shows_no_column_of_theirs(
    breakage: str,
) -> None:
    """Columns are read from the live schema, so a broken report has none to show."""
    with get_database(read_only=False) as db:
        db.execute(f'CREATE VIEW raw.pdf_statement AS SELECT 1 AS "{_HEADER}"')
    report_id = _save_report("SELECT * FROM raw.pdf_statement")
    with get_database(read_only=False) as db:
        db.execute(breakage)

    listing = asyncio.run(reports()).to_json()
    assert report_id in listing
    assert _HEADER not in listing
    refused = _run_report(report_id)
    assert refused["status"] == "error"
    assert _HEADER not in json.dumps(refused)
