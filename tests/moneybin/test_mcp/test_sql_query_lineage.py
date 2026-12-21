"""End-to-end tests for sql_query lineage-based privacy enforcement.

Verifies that:
- CRITICAL columns (routing_number) are masked (*****)
- account_id is RECORD_ID (opaque minted surrogate, spec D6) — passes through
- HIGH columns (amount) pass through in the clear
- Aggregate queries return LOW sensitivity
- Nonexistent tables return an error envelope
- Invalid SQL returns an error envelope
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import polars as pl
import pytest

from moneybin.database import get_database
from moneybin.extractors.pdf.auto_derive import derive_recipe
from moneybin.extractors.pdf.fingerprint import compute_fingerprint
from moneybin.extractors.pdf.ir import PdfDocument, PdfTable
from moneybin.extractors.pdf.metadata import capture_metadata
from moneybin.extractors.tabular.transforms import transform_dataframe
from moneybin.mcp.tools.sql import sql_query
from moneybin.protocol.envelope import ResponseEnvelope
from moneybin.repositories.gsheet_connections_repo import GSheetConnectionsRepo
from moneybin.repositories.import_previews_repo import ImportPreviewsRepo
from moneybin.repositories.tabular_formats_repo import TabularFormatsRepo


def _run(sql: str) -> ResponseEnvelope[Any]:
    return asyncio.run(sql_query(sql))  # type: ignore[arg-type]


@pytest.mark.integration
def test_sql_wall_time_mcp_json_preserves_temporal_meaning(mcp_db: object) -> None:
    result = _run("""
        SELECT date_trunc('month', DATE '2026-10-21') AS wall_time,
               TIMESTAMPTZ '2026-10-01 00:30:00+02' AS instant,
               DATE '2026-10-01' AS day,
               '2026-10-01 00:00:00' AS text,
               [{'wall_time': TIMESTAMP '2026-10-01 12:34:56.123456'}] AS nested,
               row(TIMESTAMP '2026-10-01 12:34:56') AS unnamed
    """)
    assert result.error is None
    payload = json.loads(result.to_json())
    assert payload["data"] == [
        {
            "wall_time": "2026-10-01T00:00:00.000000",
            "instant": "2026-09-30T22:30:00.000000Z",
            "day": "2026-10-01",
            "text": "2026-10-01 00:00:00",
            "nested": [{"wall_time": "2026-10-01T12:34:56.123456"}],
            "unnamed": ["2026-10-01T12:34:56.000000"],
        }
    ]


@pytest.fixture()
def _seeded_txn(mcp_db: object) -> None:  # type: ignore[type-arg]
    """Insert one transaction row so amount-based tests have data."""
    with get_database(read_only=False) as db:
        db.execute("""
            INSERT INTO core.fct_transactions
                (transaction_id, account_id, transaction_date, amount,
                 amount_absolute, transaction_direction, description,
                 category, source_type, loaded_at, updated_at)
            VALUES (
                'TXN001', 'ACC001', '2025-06-15', -42.50,
                42.50, 'expense', 'Test coffee shop',
                'Food', 'ofx', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP
            )
        """)


@pytest.mark.integration
def test_opaque_account_id_passes_through(mcp_db: object) -> None:  # type: ignore[type-arg]
    """account_id is RECORD_ID (opaque minted surrogate, spec D6) — LOW, unmasked.

    The PR-wide reclassification flipped core/app ``account_id`` from
    ACCOUNT_IDENTIFIER to RECORD_ID: it is an opaque canonical handle, not
    PII, so it passes through in the clear as the agent-readable parameter.
    Real account numbers live in ``app.account_links.ref_value``
    (still ACCOUNT_IDENTIFIER, still masked). ``test_routing_number_masked``
    covers the masked-critical-column path.
    """
    env = _run("SELECT account_id FROM core.dim_accounts LIMIT 1")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.sensitivity == "low"
    for row in env.data:
        assert row["account_id"] in {"ACC001", "ACC002"}, (
            f"account_id should pass through unmasked: {row['account_id']!r}"
        )


@pytest.mark.integration
def test_high_tier_passes_through(
    mcp_db: object,  # type: ignore[type-arg]
    _seeded_txn: None,
) -> None:
    """HIGH-tier column (amount) passes through in the clear — no consent gate."""
    env = _run("SELECT amount FROM core.fct_transactions LIMIT 1")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.sensitivity == "high"
    assert len(env.data) == 1
    # DuckDB returns DECIMAL(18,2) as Decimal; amount is not masked (HIGH passes through).
    assert isinstance(env.data[0]["amount"], (int, float, Decimal))


@pytest.mark.integration
def test_low_aggregate_is_low(
    mcp_db: object,  # type: ignore[type-arg]
    _seeded_txn: None,
) -> None:
    """COUNT(*) over a classified table yields LOW aggregate sensitivity."""
    env = _run("SELECT category, COUNT(*) AS n FROM core.fct_transactions GROUP BY 1")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.sensitivity == "low"


@pytest.mark.integration
def test_nonexistent_table_returns_error_envelope(mcp_db: object) -> None:  # type: ignore[type-arg]
    """A query against a nonexistent table returns an error envelope."""
    env = _run("SELECT * FROM core.does_not_exist")
    assert env.error is not None


@pytest.mark.integration
def test_invalid_sql_returns_error_envelope(mcp_db: object) -> None:  # type: ignore[type-arg]
    """Syntactically invalid SQL returns an error envelope."""
    env = _run("SELECT FROM WHERE )(")
    assert env.error is not None


@pytest.mark.integration
def test_write_query_returns_error_envelope(mcp_db: object) -> None:  # type: ignore[type-arg]
    """Write SQL is blocked by validate_read_only_query — returns error envelope."""
    env = _run("INSERT INTO core.fct_transactions VALUES (1)")
    assert env.error is not None


@pytest.mark.integration
def test_classes_returned_in_envelope(mcp_db: object) -> None:  # type: ignore[type-arg]
    """classes_returned is carried in the envelope (non-serialized observability)."""
    env = _run("SELECT account_id FROM core.dim_accounts LIMIT 1")
    assert env.error is None
    assert env.classes_returned is not None
    assert "record_id" in env.classes_returned
    # classes_returned is not in the wire dict
    assert "classes_returned" not in env.to_dict()


@pytest.mark.integration
def test_routing_number_masked(mcp_db: object) -> None:  # type: ignore[type-arg]
    """routing_number (CRITICAL) is masked when selected directly."""
    env = _run("SELECT routing_number FROM core.dim_accounts LIMIT 1")
    assert env.error is None
    assert env.summary.sensitivity == "critical"
    for row in env.data:
        # _mask_routing_number returns "*****"
        assert row["routing_number"] == "*****", (
            f"routing_number not masked: {row['routing_number']!r}"
        )


@pytest.mark.integration
def test_an_expression_over_a_masked_column_answers_instead_of_erroring(
    mcp_db: object,  # type: ignore[type-arg]
) -> None:
    """The pre-existing half of a defect reported against saved reports.

    ``sql_query`` and the report runner reach one transform table through one
    resolver, so ``length(last_four)`` — ``INSTITUTION_ACCOUNT_NUMBER`` by lineage,
    ``int`` at runtime — raised ``TypeError`` inside the partial mask here too, and
    the decorator turned it into ``infra_unclassified_error``: an internal-bug
    envelope for a query that is valid and answerable. Fixing it in report
    derivation, where it was reported, would have left this surface broken.
    """
    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, last_four) "
            "VALUES ('ACCLEN', '4021')"
        )

    env = _run(
        "SELECT length(last_four) AS n FROM core.dim_accounts "
        "WHERE last_four IS NOT NULL"
    )

    assert env.error is None
    assert [row["n"] for row in env.data] == ["*****"]


@pytest.mark.integration
def test_disallowed_schema_refused(mcp_db: object) -> None:  # type: ignore[type-arg]
    """Queries against schemas outside the allowlist are refused (closes the leak).

    The gate fires on the schema name before execution, so the table need not
    exist — meta.* is rejected regardless. Re-aimed from ``raw`` when M2O.2
    admitted ``raw``/``prep`` through the same gate.
    """
    env = _run("SELECT account_id FROM meta.internal_only")
    assert env.error is not None
    assert env.error.code == "sql_schema_not_allowed"


@pytest.mark.integration
def test_describe_bypasses_lineage(mcp_db: object) -> None:  # type: ignore[type-arg]
    """DESCRIBE is metadata, not row data — executes at LOW, not a lineage error."""
    env = _run("DESCRIBE core.fct_transactions")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.sensitivity == "low"
    assert len(env.data) > 0


@pytest.mark.integration
def test_truncation_sets_has_more(
    mcp_db: object,  # type: ignore[type-arg]
    _seeded_txn: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When results exceed the row cap, has_more is true and total_count > returned."""
    with get_database(read_only=False) as db:
        db.execute("""
            INSERT INTO core.fct_transactions
                (transaction_id, account_id, transaction_date, amount,
                 amount_absolute, transaction_direction, description,
                 category, source_type, loaded_at, updated_at)
            VALUES (
                'TXN002', 'ACC001', '2025-06-16', -10.00,
                10.00, 'expense', 'Second row', 'Food', 'ofx',
                CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
        """)
    # Cap at 1 row so the 2 seeded rows trigger truncation.
    monkeypatch.setattr("moneybin.mcp.tools.sql.get_max_rows", lambda: 1)
    env = _run("SELECT amount FROM core.fct_transactions")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.returned_count == 1
    assert env.summary.has_more is True
    assert env.summary.total_count > env.summary.returned_count


@pytest.mark.integration
def test_unaliased_aggregate_critical_masked(mcp_db: object) -> None:  # type: ignore[type-arg]
    """Unaliased MIN(routing_number) is masked despite the sqlglot/DuckDB name split.

    sqlglot names the projection `''` while DuckDB calls the result column
    `min(routing_number)`; name-keyed redaction would miss it and leak the
    routing number. Position-aligned redaction masks it by the real column
    name. Uses routing_number (still CRITICAL) — the canonical account_id is
    RECORD_ID per spec D6 and no longer masked.
    """
    env = _run("SELECT MIN(routing_number) FROM core.dim_accounts")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.sensitivity == "critical"
    row = env.data[0]
    (value,) = row.values()
    assert str(value).startswith("****"), (
        f"unaliased routing_number not masked: {value!r}"
    )


@pytest.mark.integration
def test_metadata_query_truncation_sets_has_more(
    mcp_db: object,  # type: ignore[type-arg]
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """DESCRIBE on a wide table truncates with has_more, not silently."""
    monkeypatch.setattr("moneybin.mcp.tools.sql.get_max_rows", lambda: 1)
    env = _run("DESCRIBE core.fct_transactions")
    assert env.error is None, f"Unexpected error: {env.error}"
    assert env.summary.returned_count == 1
    assert env.summary.has_more is True


_SOURCE_KEY = "110000000:000123456789"
_ACCOUNT_NUMBER = "000123456789"
# No digit run reaches the 8-digit floor, so only the column class can mask it.
_DASHED_SOURCE_KEY = "1234-5678-9012"


def _assert_whole_masked(sql: str, *, absent: str = _ACCOUNT_NUMBER) -> None:
    env = _run(sql)
    assert env.error is None
    assert env.summary.sensitivity == "critical"
    assert [list(row.values()) for row in env.data] == [["*****"]]
    assert absent not in env.to_json()


@pytest.mark.integration
@pytest.mark.parametrize(
    "expression",
    [
        "snapshot_json",
        "snapshot_json->>'$.data.accounts[0].source_account_key'",
        "json_extract_string(snapshot_json, '$.data.accounts[0].source_account_key')",
        "CAST(snapshot_json AS VARCHAR)",
    ],
)
@pytest.mark.parametrize("source_key", [_SOURCE_KEY, _DASHED_SOURCE_KEY])
def test_import_preview_snapshot_masked(
    mcp_db: object, expression: str, source_key: str
) -> None:
    """A preview snapshot nests source account keys that SQL sees only as text."""
    issued_at = datetime(2026, 1, 2, tzinfo=UTC)
    snapshot = {"data": {"accounts": [{"source_account_key": source_key}]}}
    with get_database(read_only=False) as db:
        repo = ImportPreviewsRepo(db)
        preview_id = repo.issue(
            file_path="/example/statement.csv",
            file_sha256="a" * 64,
            file_size_bytes=1,
            channel="tabular",
            source_bytes=b"x",
            snapshot=snapshot,
            issued_at=issued_at,
            expires_at=issued_at + timedelta(minutes=5),
            actor="test",
        )
        stored = repo.get(preview_id)
    # Confirmation replays the stored snapshot, so only the read is masked.
    assert stored is not None
    assert stored["snapshot_json"] == snapshot

    _assert_whole_masked(
        f"SELECT {expression} AS value FROM app.import_previews",  # noqa: S608  # test literals
        absent=source_key.split(":")[-1],
    )


@pytest.mark.integration
def test_import_rejection_details_masked(mcp_db: object) -> None:
    """A rejection reason quotes the unparseable cell, which can be an account key."""
    result = transform_dataframe(
        df=pl.DataFrame({
            "Date": ["2026-01-02", _SOURCE_KEY],
            "Description": ["COFFEE SHOP", "Account"],
            "Amount": ["1.00", _SOURCE_KEY],
        }),
        field_mapping={
            "transaction_date": "Date",
            "description": "Description",
            "amount": "Amount",
        },
        date_format="%Y-%m-%d",
        sign_convention="negative_is_expense",
        number_format="us",
        account_id="acct_example",
        source_file="statement.csv",
        source_type="csv",
        source_origin="example",
        import_id="import_example",
    )
    details = json.dumps([
        {"row_number": str(r.row_number), "reason": r.reason}
        for r in result.rejection_details
    ])
    assert _SOURCE_KEY in details
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.import_log
                (import_id, source_file, source_type, source_origin,
                 account_names, status, rejection_details)
            VALUES ('import_example', 'statement.csv', 'csv', 'example',
                    '[]', 'partial', ?)
            """,
            [details],
        )

    _assert_whole_masked("SELECT rejection_details FROM app.import_log")


@pytest.mark.integration
@pytest.mark.parametrize("column", ["layout_fingerprint", "extraction_recipe"])
def test_pdf_format_document_text_masked(mcp_db: object, column: str) -> None:
    """Fingerprint headers and recipe anchors are verbatim statement text."""
    summary = PdfDocument(
        source_file="statement.pdf",
        tables=[
            PdfTable(
                page=1,
                header=["Account Number", _ACCOUNT_NUMBER],
                rows=[["Opening Balance", "1.00"]],
            )
        ],
    )
    fingerprint = json.dumps(compute_fingerprint(summary))
    lines = [
        "Date of",
        f"Transaction   Account {_ACCOUNT_NUMBER}   $ Amount",
        "01/05/2026   COFFEE SHOP   25.00",
        "01/09/2026   BOOKSTORE   -40.00",
    ]
    derived = derive_recipe(
        PdfDocument(source_file="statement.pdf", text_lines=lines),
        capture_metadata("\n".join(lines)),
    )
    assert derived is not None
    recipe = derived.model_dump_json()
    assert _ACCOUNT_NUMBER in fingerprint
    assert _ACCOUNT_NUMBER in recipe
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.pdf_formats
                (name, institution_name, document_kind, layout_fingerprint,
                 front_end, extraction_recipe, routing, number_format, source)
            VALUES ('example_format', 'Example Bank', 'statement', ?,
                    'pdfplumber', ?, 'transactions', 'us', 'detected')
            """,
            [fingerprint, recipe],
        )

    _assert_whole_masked(f"SELECT {column} FROM app.pdf_formats")  # noqa: S608  # test literal


@pytest.mark.integration
@pytest.mark.parametrize(
    "expression",
    [
        "header_signature",
        "field_mapping",
        "header_signature->>'$[1]'",
        "json_extract_string(field_mapping, '$.amount')",
    ],
)
def test_tabular_format_header_text_masked(mcp_db: object, expression: str) -> None:
    """A saved format keeps the file's header cells verbatim."""
    header = f"Amount {_DASHED_SOURCE_KEY}"
    with get_database(read_only=False) as db:
        TabularFormatsRepo(db).set(
            name="example_format",
            institution_name="Example Bank",
            file_type="csv",
            delimiter=",",
            encoding="utf-8",
            skip_rows=0,
            sheet=None,
            header_signature=["Date", header],
            field_mapping={"transaction_date": "Date", "amount": header},
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
            number_format="us",
            skip_trailing_patterns=None,
            multi_account=False,
            source="detected",
            times_used=1,
            last_used_at=None,
            actor="test",
        )

    _assert_whole_masked(
        f"SELECT {expression} AS value FROM app.tabular_formats",  # noqa: S608  # test literals
        absent=_DASHED_SOURCE_KEY,
    )


@pytest.mark.integration
@pytest.mark.parametrize(
    "expression",
    [
        "header_signature",
        "column_mapping",
        "header_signature->>'$[1]'",
        "json_keys(column_mapping)[2]",
    ],
)
def test_gsheet_connection_header_text_masked(mcp_db: object, expression: str) -> None:
    """A connection keeps the sheet's header cells, as keys of the mapping."""
    header = f"Amount {_DASHED_SOURCE_KEY}"
    with get_database(read_only=False) as db:
        GSheetConnectionsRepo(db).insert(
            spreadsheet_id="example_sheet",
            sheet_gid=0,
            sheet_name="Sheet1",
            workbook_name="Example",
            adapter="transactions",
            alias=None,
            account_id="acct_example",
            account_name=None,
            column_mapping={"Date": "transaction_date", header: "amount"},
            header_signature=["Date", header],
            date_format="%Y-%m-%d",
            sign_convention="negative_is_expense",
            number_format="us",
            skip_rows=0,
            skip_trailing_patterns=None,
            actor="test",
        )

    _assert_whole_masked(
        f"SELECT {expression} AS value FROM app.gsheet_connections",  # noqa: S608  # test literals
        absent=_DASHED_SOURCE_KEY,
    )


@pytest.mark.integration
def test_pdf_format_field_mapping_masked(mcp_db: object) -> None:
    """The mapping masks like its tabular and gsheet counterparts."""
    mapping = json.dumps({"amount": f"Amount {_DASHED_SOURCE_KEY}"})
    with get_database(read_only=False) as db:
        db.execute(
            """
            INSERT INTO app.pdf_formats
                (name, institution_name, document_kind, layout_fingerprint,
                 front_end, extraction_recipe, field_mapping, routing,
                 number_format, source)
            VALUES ('example_format', 'Example Bank', 'statement', '{}',
                    'pdfplumber', '{}', ?, 'transactions', 'us', 'detected')
            """,
            [mapping],
        )

    _assert_whole_masked(
        "SELECT field_mapping FROM app.pdf_formats", absent=_DASHED_SOURCE_KEY
    )
