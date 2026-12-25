"""Local export renderer contract tests."""

from __future__ import annotations

import csv
import hashlib
import json
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from openpyxl import load_workbook

import moneybin.exports.renderers as renderers
from moneybin.exports.local import validate_xlsx
from moneybin.exports.redaction import apply_export_redaction
from moneybin.exports.renderers import (
    decode_csv_cell,
    normalize_tabular_cell,
    render_csv,
    render_parquet,
    render_xlsx,
)
from moneybin.exports.snapshot import (
    ExportProvenance,
    ExportSubject,
    PreparedColumn,
    PreparedExport,
    PreparedTable,
    build_data_dictionary,
    prepared_table_checksum,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.tables import TableRef


def make_snapshot(*, report: bool = False) -> PreparedExport:
    columns = (
        PreparedColumn("entry_id", "INTEGER", DataClass.AGGREGATE),
        PreparedColumn("amount", "DECIMAL(18,2)", DataClass.TXN_AMOUNT),
        PreparedColumn("entry_date", "DATE", DataClass.TXN_DATE),
        PreparedColumn(
            "recorded_at", "TIMESTAMP WITH TIME ZONE", DataClass.TIMESTAMP_OBSERVABILITY
        ),
        PreparedColumn("note", "VARCHAR", DataClass.DESCRIPTION),
    )
    rows = (
        (
            1,
            Decimal("12.30"),
            date(2026, 7, 20),
            datetime(2026, 7, 20, 8, 9, 10, tzinfo=UTC),
            "café, quoted",
        ),
        (2, Decimal("-4.50"), date(2026, 7, 21), None, None),
    )
    table = PreparedTable(
        name="activity",
        source=TableRef("reports", "activity"),
        columns=columns,
        rows=rows,
        checksum_sha256=prepared_table_checksum(columns, rows),
    )
    tables = (table,)
    return PreparedExport(
        artifact_version=2,
        profile="personal",
        created_at=datetime(2026, 7, 21, 18, 42, 33, tzinfo=UTC),
        subject=ExportSubject(
            kind="report" if report else "bundle",
            report_id="test:activity" if report else None,
            parameters={"days": 30} if report else None,
        ),
        redaction_mode="redacted",
        tables=tables,
        data_dictionary=build_data_dictionary(tables),
        provenance=(
            ExportProvenance(
                build={"version": "0.0.0", "revision": "test"},
                report_id="test:activity",
                receipt={"lineage": ["reports.activity"], "sql": None},
            )
            if report
            else None
        ),
    )


def make_text_snapshot(
    values: Sequence[str | None],
    *,
    column_name: str = "note",
    table_names: Sequence[str] = ("activity",),
) -> PreparedExport:
    columns = (PreparedColumn(column_name, "VARCHAR", DataClass.DESCRIPTION),)
    rows = tuple((value,) for value in values)
    tables = tuple(
        PreparedTable(
            name=name,
            source=TableRef("reports", f"table_{index}"),
            columns=columns,
            rows=rows,
            checksum_sha256=prepared_table_checksum(columns, rows),
        )
        for index, name in enumerate(table_names)
    )
    return PreparedExport(
        artifact_version=2,
        profile="personal",
        created_at=datetime(2026, 7, 21, 18, 42, 33, tzinfo=UTC),
        subject=ExportSubject(kind="bundle"),
        redaction_mode="redacted",
        tables=tables,
        data_dictionary=build_data_dictionary(tables),
        provenance=None,
    )


def test_csv_round_trips_typed_values_through_duckdb(tmp_path: Path) -> None:
    rendered = render_csv(make_snapshot(), tmp_path / "bundle")

    relation = duckdb.read_csv(
        str(rendered.table_files["activity"]),
        header=True,
        columns={
            "entry_id": "INTEGER",
            "amount": "DECIMAL(18,2)",
            "entry_date": "DATE",
            "recorded_at": "TIMESTAMP WITH TIME ZONE",
            "note": "VARCHAR",
        },
        na_values="\\N",
    )

    assert relation.columns == [
        "entry_id",
        "amount",
        "entry_date",
        "recorded_at",
        "note",
    ]
    assert relation.fetchall() == list(make_snapshot().tables[0].rows)


def test_normalize_tabular_cell_rejects_unsupported_types() -> None:
    """Unknown prepared values must not silently stringify into an export."""
    with pytest.raises(TypeError, match="Unsupported export cell value"):
        normalize_tabular_cell(object())


def test_csv_null_escape_and_formula_contract_round_trips_losslessly(
    tmp_path: Path,
) -> None:
    values = (
        None,
        r"\N",
        r"\escape",
        "=SUM(A1:A2)",
        "+cmd",
        "-cmd",
        "@cmd",
        "\tcmd",
        "\rcmd",
        "\ncmd",
        "＝cmd",
        "＋cmd",
        "－cmd",
        "＠cmd",
    )
    rendered = render_csv(make_text_snapshot(values), tmp_path / "bundle")

    relation = duckdb.read_csv(
        str(rendered.table_files["activity"]),
        header=True,
        columns={"note": "VARCHAR"},
        na_values=r"\N",
    )
    encoded = [row[0] for row in relation.fetchall()]
    decoded = [decode_csv_cell(value) for value in encoded]
    manifest = json.loads((rendered.path / "manifest.json").read_text())

    assert encoded == [
        None,
        r"\\N",
        r"\\escape",
        r"\=SUM(A1:A2)",
        r"\+cmd",
        r"\-cmd",
        r"\@cmd",
        "\\\tcmd",
        "\\\rcmd",
        "\\\ncmd",
        "\\＝cmd",
        "\\＋cmd",
        "\\－cmd",
        "\\＠cmd",
    ]
    assert decoded == list(values)
    assert manifest["csv_encoding"] == {
        "scheme": "moneybin.csv-cell",
        "version": 2,
        "null": r"\N",
        "escape": "\\",
        "escaped_prefixes": [
            "\\",
            "=",
            "+",
            "-",
            "@",
            "\t",
            "\r",
            "\n",
            "＝",
            "＋",
            "－",
            "＠",
        ],
    }


def test_csv_formula_leading_header_uses_the_reversible_escape_contract(
    tmp_path: Path,
) -> None:
    rendered = render_csv(
        make_text_snapshot(("value",), column_name="=formula"),
        tmp_path / "bundle",
    )

    relation = duckdb.read_csv(
        str(rendered.table_files["activity"]),
        header=True,
        all_varchar=True,
    )

    assert relation.columns == [r"\=formula"]
    assert decode_csv_cell(relation.columns[0]) == "=formula"


def test_csv_added_formula_prefixes_are_reversibly_escaped_in_headers(
    tmp_path: Path,
) -> None:
    prefixes = ("\t", "\r", "\n", "＝", "＋", "－", "＠")

    for index, prefix in enumerate(prefixes):
        rendered = render_csv(
            make_text_snapshot(("value",), column_name=f"{prefix}formula"),
            tmp_path / f"bundle-{index}",
        )
        with rendered.table_files["activity"].open(
            encoding="utf-8", newline=""
        ) as handle:
            encoded_header = next(csv.reader(handle))[0]

        assert encoded_header == f"\\{prefix}formula"
        assert decode_csv_cell(encoded_header) == f"{prefix}formula"


def test_parquet_round_trips_native_typed_values_through_duckdb(
    tmp_path: Path,
) -> None:
    rendered = render_parquet(make_snapshot(), tmp_path / "bundle")

    relation = duckdb.read_parquet(str(rendered.table_files["activity"]))

    assert relation.columns == [
        "entry_id",
        "amount",
        "entry_date",
        "recorded_at",
        "note",
    ]
    assert relation.fetchall() == list(make_snapshot().tables[0].rows)


def test_parquet_writes_an_unmasked_json_column_as_text(tmp_path: Path) -> None:
    """A saved report over ``raw.pdf_seeds`` returns JSON, which is not masked."""
    columns = (PreparedColumn("row_data", "JSON", DataClass.INTERNAL),)
    rows = (('{"ref": "12345678"}',),)
    table = PreparedTable(
        name="probe",
        source=TableRef("reports", "probe"),
        columns=columns,
        rows=rows,
        checksum_sha256=prepared_table_checksum(columns, rows),
    )
    snapshot = replace(
        make_snapshot(report=True),
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )

    rendered = render_parquet(snapshot, tmp_path / "bundle")

    relation = duckdb.read_parquet(str(rendered.table_files["probe"]))
    assert relation.fetchall() == [('{"ref": "12345678"}',)]


def test_parquet_writes_a_masked_column_whose_value_is_no_longer_a_number(
    tmp_path: Path,
) -> None:
    """The typed channel is the one a retyped mask breaks; CSV never notices.

    Parquet declares its schema up front from ``PreparedColumn.duckdb_type``, so
    a masked value that is no longer the declared type fails the whole artifact
    with ``ArrowInvalid`` rather than one cell. Redaction is what changes the
    value, so redaction is what has to move the type — asserting on the declared
    string alone would leave that unproven, since only a real write exercises
    ``parquet_schema_for``.
    """
    columns = (
        PreparedColumn("account_len", "BIGINT", DataClass.INSTITUTION_ACCOUNT_NUMBER),
        PreparedColumn("amount", "DECIMAL(18,2)", DataClass.TXN_AMOUNT),
    )
    rows = ((4, Decimal("12.30")),)
    table = PreparedTable(
        name="probe",
        source=TableRef("reports", "probe"),
        columns=columns,
        rows=rows,
        checksum_sha256=prepared_table_checksum(columns, rows),
    )
    unredacted = replace(
        make_snapshot(report=True),
        redaction_mode="unredacted",
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )

    rendered = render_parquet(
        apply_export_redaction(unredacted, "redacted"), tmp_path / "bundle"
    )

    relation = duckdb.read_parquet(str(rendered.table_files["probe"]))
    assert relation.columns == ["account_len", "amount"]
    # The masked column arrives as text; the passthrough column keeps its own type.
    assert relation.fetchall() == [("*****", Decimal("12.30"))]
    assert pq.read_schema(  # type: ignore[reportUnknownMemberType]  # pyarrow lacks complete type stubs
        rendered.table_files["probe"]
    ) == pa.schema([
        pa.field("account_len", pa.string()),
        pa.field("amount", pa.decimal128(18, 2)),
    ])


def test_parquet_schema_follows_prepared_columns_for_empty_values(
    tmp_path: Path,
) -> None:
    """All-null columns retain their declared DuckDB-compatible types."""
    snapshot = make_snapshot()
    columns = (
        PreparedColumn("entry_id", "INTEGER", DataClass.AGGREGATE),
        PreparedColumn("amount", "DECIMAL(18,2)", DataClass.TXN_AMOUNT),
        PreparedColumn("note", "VARCHAR", DataClass.DESCRIPTION),
    )
    rows = ((None, None, None),)
    table = PreparedTable(
        name="empty",
        source=TableRef("reports", "empty"),
        columns=columns,
        rows=rows,
        checksum_sha256=prepared_table_checksum(columns, rows),
    )
    empty_snapshot = replace(
        snapshot,
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )

    rendered = render_parquet(empty_snapshot, tmp_path / "bundle")

    assert pq.read_schema(  # type: ignore[reportUnknownMemberType]  # pyarrow lacks complete type stubs
        rendered.table_files["empty"]
    ) == pa.schema([
        pa.field("entry_id", pa.int32()),
        pa.field("amount", pa.decimal128(18, 2)),
        pa.field("note", pa.string()),
    ])


def test_parquet_rendering_never_uses_duckdb_default_connection(tmp_path: Path) -> None:
    """Rendering an in-memory snapshot must not create a DuckDB spill path."""
    assert not hasattr(renderers, "duckdb")

    render_parquet(make_snapshot(), tmp_path / "bundle")


def test_bundle_manifest_and_sidecars_come_from_the_prepared_snapshot(
    tmp_path: Path,
) -> None:
    snapshot = make_snapshot(report=True)
    rendered = render_csv(snapshot, tmp_path / "bundle")

    manifest = json.loads((rendered.path / "manifest.json").read_text())
    dictionary = json.loads((rendered.path / "data-dictionary.json").read_text())
    table_path = rendered.table_files["activity"]
    table_digest = hashlib.sha256(table_path.read_bytes()).hexdigest()

    assert manifest["created_at"] == "2026-07-21T18:42:33.000000Z"
    assert manifest["format"] == "csv"
    assert manifest["redaction_mode"] == "redacted"
    assert manifest["subject"]["report_id"] == "test:activity"
    assert manifest["provenance"]["receipt"]["lineage"] == ["reports.activity"]
    assert manifest["tables"] == [
        {
            "name": "activity",
            "source": "reports.activity",
            "row_count": 2,
            "checksum_sha256": snapshot.tables[0].checksum_sha256,
            "file": "tables/activity.csv",
            "file_checksum_sha256": table_digest,
            "columns": [
                {
                    "name": column.name,
                    "duckdb_type": column.duckdb_type,
                    "data_class": column.data_class.value,
                }
                for column in snapshot.tables[0].columns
            ],
        }
    ]
    assert dictionary == snapshot.data_dictionary
    assert (rendered.path / "checksums.sha256").read_text() == (
        f"{table_digest}  tables/activity.csv\n"
    )


def test_bundle_normalizes_colon_bearing_report_table_name_for_portable_path(
    tmp_path: Path,
) -> None:
    snapshot = make_snapshot(report=True)
    table = replace(snapshot.tables[0], name="test:activity")
    report_snapshot = replace(
        snapshot,
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )

    rendered = render_csv(report_snapshot, tmp_path / "bundle")

    assert rendered.table_files == {
        "test:activity": rendered.path / "tables" / "test_activity.csv"
    }
    assert rendered.manifest["tables"][0]["file"] == "tables/test_activity.csv"  # type: ignore[index]


def test_xlsx_contains_data_and_visible_receipt_sheets(tmp_path: Path) -> None:
    rendered = render_xlsx(make_snapshot(report=True), tmp_path)

    workbook = load_workbook(rendered.path, data_only=True)

    assert workbook.sheetnames == [
        "activity",
        "MoneyBin Manifest",
        "MoneyBin Data Dictionary",
    ]
    assert all(workbook[name].sheet_state == "visible" for name in workbook.sheetnames)
    assert list(workbook["activity"].values) == [
        ("entry_id", "amount", "entry_date", "recorded_at", "note"),
        (1, "12.30", "2026-07-20", "2026-07-20T08:09:10.000000Z", "café, quoted"),
        (2, "-4.50", "2026-07-21", None, None),
    ]
    manifest = json.loads(workbook["MoneyBin Manifest"]["A2"].value)
    dictionary = json.loads(workbook["MoneyBin Data Dictionary"]["A2"].value)
    assert manifest["format"] == "xlsx"
    assert manifest["tables"][0]["worksheet"] == "activity"
    assert manifest["tables"][0]["checksum_sha256"] == (
        make_snapshot().tables[0].checksum_sha256
    )
    assert dictionary == make_snapshot().data_dictionary


def test_xlsx_formula_leading_strings_remain_exact_literal_text(tmp_path: Path) -> None:
    values = ("=SUM(A1:A2)", "+cmd", "-cmd", "@cmd")
    rendered = render_xlsx(make_text_snapshot(values), tmp_path)

    workbook = load_workbook(rendered.path, data_only=False)
    cells = list(workbook["activity"]["A"])[1:]

    assert [cell.value for cell in cells] == list(values)
    assert [cell.data_type for cell in cells] == ["s", "s", "s", "s"]


def test_xlsx_preserves_empty_strings_distinct_from_null(tmp_path: Path) -> None:
    """XLSX validation decodes a reversible empty-string representation."""
    snapshot = make_text_snapshot(("", None, r"\E"))
    rendered = render_xlsx(snapshot, tmp_path)

    validate_xlsx(rendered.path, snapshot)


def test_xlsx_splits_large_receipt_json_across_metadata_cells(tmp_path: Path) -> None:
    snapshot = replace(
        make_snapshot(report=True),
        provenance=ExportProvenance(
            build={"version": "0.0.0", "revision": "test"},
            report_id="test:activity",
            receipt={"lineage": ["reports.activity"], "sql": "x" * 40_000},
        ),
    )

    rendered = render_xlsx(snapshot, tmp_path)
    workbook = load_workbook(rendered.path, data_only=True)

    assert workbook["MoneyBin Manifest"].max_row > 2
    validate_xlsx(rendered.path, snapshot)


def test_parquet_supports_list_and_struct_prepared_columns(tmp_path: Path) -> None:
    columns = (
        PreparedColumn("tags", "VARCHAR[]", DataClass.DESCRIPTION),
        PreparedColumn(
            "splits",
            "STRUCT(split_id VARCHAR, amount DECIMAL(18,2))[]",
            DataClass.TXN_AMOUNT,
        ),
    )
    rows = ((["work"], [{"split_id": "split-1", "amount": Decimal("12.30")}]),)
    table = PreparedTable(
        name="nested",
        source=TableRef("reports", "nested"),
        columns=columns,
        rows=rows,
        checksum_sha256="nested-checksum",
    )
    snapshot = replace(
        make_snapshot(),
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )

    rendered = render_parquet(snapshot, tmp_path)
    result = cast(
        pa.Table,
        pq.read_table(rendered.table_files["nested"]),  # type: ignore[reportUnknownMemberType]  # pyarrow has incomplete stubs
    )

    assert result.schema == pa.schema([
        pa.field("tags", pa.list_(pa.string())),
        pa.field(
            "splits",
            pa.list_(
                pa.struct([
                    pa.field("split_id", pa.string()),
                    pa.field("amount", pa.decimal128(18, 2)),
                ])
            ),
        ),
    ])
    assert result.to_pylist() == [
        {
            "tags": ["work"],
            "splits": [{"split_id": "split-1", "amount": Decimal("12.30")}],
        }  # fmt: skip
    ]


def test_xlsx_worksheet_names_avoid_case_insensitive_and_receipt_collisions(
    tmp_path: Path,
) -> None:
    snapshot = make_text_snapshot(
        ("value",),
        table_names=("activity", "ACTIVITY", "MoneyBin Manifest"),
    )

    rendered = render_xlsx(snapshot, tmp_path)
    workbook = load_workbook(rendered.path, data_only=True)

    assert workbook.sheetnames == [
        "activity",
        "ACTIVITY-2",
        "MoneyBin Manifest-2",
        "MoneyBin Manifest",
        "MoneyBin Data Dictionary",
    ]
    assert len({name.casefold() for name in workbook.sheetnames}) == len(
        workbook.sheetnames
    )


def test_utc_export_checksums_and_csv_are_offset_invariant(tmp_path: Path) -> None:
    """Canonical artifact bytes represent an instant identically across offsets."""
    from moneybin.exports.snapshot import ARTIFACT_VERSION

    columns = (
        PreparedColumn(
            "at", "TIMESTAMP WITH TIME ZONE", DataClass.TIMESTAMP_OBSERVABILITY
        ),
        PreparedColumn("day", "DATE", DataClass.TXN_DATE),
        PreparedColumn("amount", "DECIMAL(18,2)", DataClass.TXN_AMOUNT),
    )
    first = datetime.fromisoformat("2026-10-01T09:00:00.1-04:00")
    second = datetime.fromisoformat("2026-10-01T13:00:00.100000Z")
    rows = ((first, date(2026, 10, 1), Decimal("12.30")),)
    other = ((second, date(2026, 10, 1), Decimal("12.30")),)
    digest = prepared_table_checksum(columns, rows)
    assert digest == prepared_table_checksum(columns, other)
    table = PreparedTable(
        name="instants", source=None, columns=columns, rows=rows, checksum_sha256=digest
    )
    snapshot = replace(
        make_snapshot(),
        artifact_version=ARTIFACT_VERSION,
        created_at=first,
        tables=(table,),
        _data_dictionary=build_data_dictionary((table,)),
    )
    rendered = render_csv(snapshot, tmp_path / "utc")
    assert rendered.manifest["artifact_version"] == 2
    assert rendered.manifest["created_at"] == "2026-10-01T13:00:00.100000Z"
    path = rendered.table_files["instants"]
    assert (
        path.read_text()
        == "at,day,amount\n2026-10-01T13:00:00.100000Z,2026-10-01,12.30\n"
    )
    encoded = json.dumps(rendered.manifest)
    assert "2026-10-01T13:00:00.100000Z" in encoded
    expected_digest = hashlib.sha256(path.read_bytes()).hexdigest()
    assert (
        rendered.path / "checksums.sha256"
    ).read_text() == f"{expected_digest}  tables/instants.csv\n"
