# src/moneybin/privacy/sql_query.py
"""Privacy-enforcing read-only SQL execution shared by the MCP and CLI surfaces.

This is the shared primitive behind the ``sql_query`` MCP tool and the
``moneybin sql query`` CLI command. Both surfaces call
:func:`execute_sql_query`, so privacy enforcement is
structural rather than per-surface: the read-only gate, the queryable-schema
allowlist, and the masked views a query runs against all live here, below the
adapters. Neither surface can hand a query the real account numbers, and a
future third surface inherits the same guarantee by calling this primitive.

The read-only validation (``validate_read_only_query`` and its safety regexes)
lives here too — it is a SQL-safety primitive alongside ``sql_lineage`` and
``redaction``, not an MCP concern.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import duckdb
from sqlglot import exp

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.masked_views import is_stand_in, masked_views, table_classes
from moneybin.privacy.sql_lineage import (
    FAIL_CLOSED_CLASS,
    SchemaSnapshot,
    SqlParseError,
    SqlSchemaError,
    column_class,
    expand_star,
    get_current_schema_snapshot,
    input_columns,
    input_tier,
    is_data_query,
    is_metadata_query,
    is_multi_statement,
    is_pdf_seed_table,
    parse_cached,
    reads_pdf_seeds,
    resolve_output_classes,
    tables_in_scope,
    tables_outside_schemas,
)
from moneybin.privacy.taxonomy import DataClass, Tier
from moneybin.sql_digest import sql_digest
from moneybin.sqlmesh_registry import unbuilt_read_error

logger = logging.getLogger(__name__)

# Data queries may reference these schemas: core/app (CLASSIFICATION registry),
# reports (declared @report classes, ADR-013), and raw/prep (a short CRITICAL
# declaration in INTERNAL_CRITICAL, everything else readable). meta/seeds stay
# internal — no consumer need has surfaced.
#
# Admitting a schema here is only half the gate: `get_current_schema_snapshot`
# must ALSO cover it, or no masked view is built for its tables and every query
# over them fails to bind. The two lists move together.
ALLOWED_QUERY_SCHEMAS = frozenset({"core", "app", "reports", "raw", "prep"})

# --- Read-only / file-access safety gate -----------------------------------
# DuckDB table-valued functions that read local files or make network requests.
# These pass the read-only prefix check (SELECT/WITH) but can exfiltrate data.
# Includes scan_* and legacy parquet_scan aliases (resolve identically to read_*).
# glob() is matched as a function call only — \bglob\b would false-positive on
# DuckDB's GLOB infix comparison operator (e.g. WHERE desc GLOB '*AMAZON*').
_FILE_ACCESS_FUNCTIONS = re.compile(
    r"\b(read_csv|read_csv_auto|read_parquet|read_json|read_json_auto|"
    r"read_ndjson|read_text|read_blob|read_delta|read_iceberg|"
    r"scan_parquet|scan_csv|scan_csv_auto|scan_json|scan_ndjson|parquet_scan|"
    r"glob)\s*\(",
    re.IGNORECASE,
)

# URL scheme literals used as path arguments to DuckDB table scans when httpfs
# is loaded. These bypass function-name matching because DuckDB accepts
# `SELECT * FROM 'https://evil.com/data.parquet'` with no function keyword.
#
# This list mirrors the remote filesystems the connection seal disables
# (`_DISABLED_FILESYSTEMS` in database.py): http/https + the S3-served schemes
# (s3/gcs/gs/r2) + hf (HuggingFace) + az (azure, blocked at extension-load).
# This validator and the connection seal are deliberate defense-in-depth for
# each other: the seal is the hard boundary (DuckDB refuses the scheme even if
# this regex misses it), and this layer rejects the query earlier with a clear
# message. Keep the two lists in sync when either changes.
_URL_SCHEME_PATTERNS = re.compile(
    r"(https?://|s3://|az://|gcs://|gs://|r2://|hf://)",
    re.IGNORECASE,
)

# DuckDB replacement scans can read files with `FROM 'path/to/file.csv'`
# without using read_csv/read_parquet. A single-quoted table source is not a
# normal catalog table reference, so reject it before execution.
_QUOTED_TABLE_SCAN = re.compile(
    r"(?<!')\b(FROM|JOIN)\s*'[^']+'",
    re.IGNORECASE,
)

# Patterns that indicate read-only SQL statements.
#
# The rule behind this list is one line: a statement is executable only if the
# schema gate can resolve every table it names. SELECT/WITH and DESCRIBE expose
# real `exp.Table` nodes and qualify; SHOW names no table at all, so there is
# nothing to resolve. The prefix admits the keyword only: `is_metadata_query`
# then refuses a DESCRIBE of anything but a plain table.
#
# PRAGMA and EXPLAIN are deliberately absent because they fail that test in the
# most dangerous way — they reference tables while hiding them from the gate. A
# PRAGMA's target is a string literal inside an `exp.Anonymous` call; an
# EXPLAIN's entire payload stays unparsed inside an `exp.Command` (sqlglot has
# no DuckDB EXPLAIN node). `find_all(exp.Table)` returns nothing for either, so
# both sail through a check that never examined anything.
#
# Both were live: `PRAGMA storage_info('<table>')` reports per-segment `stats`
# that are a cleartext PREFIX of the stored values, returning a CRITICAL routing
# number's first eight digits unmasked at LOW; and `EXPLAIN ANALYZE` EXECUTES
# its inner query, reaching `raw`/`prep` and reporting their column names and
# row counts from a path meant to return schema text.
_READ_ONLY_PREFIXES = re.compile(
    r"^\s*(SELECT|WITH|DESCRIBE|SHOW)\b",
    re.IGNORECASE,
)

# Concrete sqlglot expression types for every write operation this gate
# refuses (even nested inside a CTE). Structural, not textual: a query is
# checked by what it PARSES to, so an ordinary word that merely LOOKS like a
# keyword — inside a string literal (`'export'`, `e'export'`, `$$export$$`),
# a quoted identifier (`"update"`), or a `-- comment` — can never trip this,
# because none of those produce one of these node types. `find_all` walks the
# whole tree, so a write buried in a CTE or a semicolon-separated second
# statement is still caught (`SELECT 1; DROP TABLE x` verified).
#
# Only 8 of these are reachable nested inside a CTE under sqlglot's own
# grammar (verified): Insert, Update, Delete, Create, Drop, Attach, Detach,
# Merge. TruncateTable, Alter, and Copy are NOT — `WITH x AS (TRUNCATE TABLE
# y) SELECT 1 FROM x` (and the ALTER/COPY equivalents) is a sqlglot
# `ParseError`, so those three can only ever appear as a bare top-level
# statement, which `_READ_ONLY_PREFIXES` above already refuses before this
# check runs. They stay in the tuple as defense-in-depth against that prefix
# check ever loosening, not because this check currently reaches them.
#
# `EXPORT DATABASE`, `IMPORT DATABASE`, and bare `REPLACE INTO` have no
# dedicated sqlglot node for the duckdb dialect at all (`REPLACE INTO` isn't
# even valid DuckDB syntax — only `INSERT OR REPLACE INTO`, which parses as
# `exp.Insert`) and are not in this tuple. That's safe for the same structural
# reason: each is a top-level-only statement DuckDB's own grammar refuses
# anywhere but the start of a query (verified: `WITH x AS (SELECT 1) EXPORT
# DATABASE 'dir'` is a DuckDB parser error, not a valid nested form) — a bare
# occurrence is refused above by `_READ_ONLY_PREFIXES`, and a WITH-prefixed
# attempt fails to parse at all, which this function defers to the caller
# (see the `except SqlParseError` below) and `execute_sql_query`'s own parse
# then reports as `sql_invalid_query`. The same holds for DDL sqlglot falls
# back to a generic `exp.Command` for (e.g. `ALTER SEQUENCE ... RESTART`,
# `DROP TYPE`, `CREATE TYPE ... AS ENUM`) — verified each is likewise rejected
# by DuckDB when following `WITH x AS (SELECT 1)`.
_WRITE_EXPRESSION_TYPES = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Create,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
    exp.Merge,
    exp.Copy,
    exp.Attach,
    exp.Detach,
)


def _contains_write_operation(tree: exp.Expr) -> bool:
    return any(tree.find_all(*_WRITE_EXPRESSION_TYPES))


STAND_IN_NOTE = (
    "Hidden values here are stand-ins such as ****5678~a3b54a21, which match only "
    "the same value in another hidden column."
)

# This primitive backs both the MCP tool and `moneybin sql query`, and the CLI
# has no `sql_schema` counterpart, so schema-discovery guidance names each
# surface's own path: the cheap catalog over MCP, SHOW ALL TABLES on the CLI.
SCHEMA_DISCOVERY_HINT = (
    "Over MCP, call the sql_schema tool for a compact catalog "
    "(table='<schema>.*' lists one schema); from `moneybin sql query`, "
    "SHOW ALL TABLES lists what exists."
)


def validate_read_only_query(sql: str) -> str | None:
    """Validate that a SQL query is read-only.

    Args:
        sql: The SQL query string to validate.

    Returns:
        None if the query is valid, or an error message string if rejected.
    """
    stripped = sql.strip()

    if not stripped:
        return "Empty query is not allowed."

    if not _READ_ONLY_PREFIXES.match(stripped):
        return (
            "Only read-only queries are allowed. "
            "Queries must start with SELECT, WITH, DESCRIBE, or SHOW. "
            "PRAGMA and EXPLAIN are not supported; use DESCRIBE <table> to "
            f"inspect one table. {SCHEMA_DISCOVERY_HINT}"
        )

    if _FILE_ACCESS_FUNCTIONS.search(stripped):
        return (
            "File-access functions (read_csv, read_parquet, read_json, glob, etc.) "
            "are not allowed."
        )

    if _URL_SCHEME_PATTERNS.search(stripped):
        return (
            "URL literals (https://, s3://, etc.) are not allowed. "
            "Queries must read from database tables only."
        )

    if _QUOTED_TABLE_SCAN.search(stripped):
        return (
            "Quoted file/table path scans are not allowed. "
            "Queries must read from database tables only."
        )

    # A parse error here is not this gate's to report: return None and let the
    # caller's own parse surface it with its own error code. Both remaining
    # checks need the parsed tree, so parse once here and reuse it for both —
    # `execute_sql_query` parses again on its own (unstripped) copy of the
    # query text, a separate `parse_cached` cache entry whenever the query
    # carries leading/trailing whitespace; this only dedupes the two checks
    # in this function.
    try:
        tree = parse_cached(stripped)
    except SqlParseError:
        return None

    if _contains_write_operation(tree):
        return (
            "Write operations (INSERT, UPDATE, DELETE, DROP, CREATE, ALTER, etc.) "
            "are not allowed."
        )

    # Every statement in `SELECT 1; SELECT routing_number FROM ...` is
    # individually a legal read, so none of the checks above fire — but DuckDB
    # returns the LAST statement's rows while classification reads the first.
    if is_multi_statement(tree):
        return "Queries must be one statement; remove the extra ';'-separated SQL."

    return None


@dataclass(frozen=True)
class SqlQueryResult:
    """Outcome of a privacy-enforced SQL query, ready for either surface.

    ``records`` come from masked views, so both adapters consume them as-is.
    ``classes_read`` is the class of every column the query read, filters
    included — empty for metadata (DESCRIBE/SHOW) queries, which read no rows.
    """

    records: list[dict[str, Any]]
    columns: list[str]
    classes_read: frozenset[DataClass]
    total_count: int
    truncated: bool
    is_metadata: bool = False
    reads_stand_ins: bool = False
    """Whether a column read holds stand-ins for real identifiers."""

    @property
    def tier(self) -> Tier:
        """The highest tier the query read; LOW when it read no columns."""
        return max((c.tier for c in self.classes_read), default=Tier.LOW)

    @property
    def classes_returned(self) -> list[str]:
        """Sorted data-class values for the envelope/audit.

        ``["aggregate"]`` when the query read no column (metadata or a bare
        row count).
        """
        return sorted(c.value for c in self.classes_read) or ["aggregate"]


def _fetch(
    db: Database, query: str, max_rows: int
) -> tuple[list[str], list[Any], bool]:
    """Execute ``query`` read-only and fetch up to ``max_rows`` (+1 to detect more)."""
    # Security: the caller validated the query is read-only and free of
    # file-access vectors; the entire string is intentionally user SQL and
    # cannot be parameterized.
    result = db.execute(query)  # read-only, validated by caller
    columns = [desc[0] for desc in result.description]
    rows = result.fetchmany(max_rows + 1)
    truncated = len(rows) > max_rows
    return columns, rows[:max_rows], truncated


def _shown_schema(tree: exp.Expr) -> str | None:
    """The schema a ``SHOW ... FROM <schema>`` is scoped to, if it names one.

    sqlglot parses that identifier into a ``Table`` node's NAME slot with no
    ``db``, so the generic table walk reads it as a *table* called ``core`` —
    finds no such table, and refuses ``SHOW TABLES FROM core`` for naming an
    unknown one, with a message that lists ``core`` among the allowed schemas.
    It is a schema; check it as one. (``SHOW TABLES FROM raw`` was refused
    before this, but by that same accident rather than by the schema rule.)

    A catalog-qualified form (``SHOW TABLES FROM cat.sch``) fills ``db`` and
    returns None here, falling through to the generic walk, which refuses it —
    the conservative answer for a shape this gate cannot resolve.
    """
    if not isinstance(tree, exp.Show):
        return None
    source = tree.args.get("from_")
    if isinstance(source, exp.Table) and not source.db:
        return source.name.lower()
    return None


def refuse_disallowed_schemas(
    tree: exp.Expr,
    snapshot: SchemaSnapshot,
    *,
    code: str = error_codes.SQL_SCHEMA_NOT_ALLOWED,
) -> None:
    """Raise unless every schema ``tree`` reaches is an allowed one.

    Shared by the data and metadata paths so both refuse the same targets with
    the same code and message — a caller must not be able to learn which
    spelling the gate forgot about.

    A catalog-qualified name is refused whatever its schema: it would read the
    real table behind the masked view.
    """
    if any(table.catalog for table in tree.find_all(exp.Table)):
        raise UserError(
            "Name a table as <schema>.<table>, without the database name.",
            code=code,
            hint=SCHEMA_DISCOVERY_HINT,
        )
    shown = _shown_schema(tree)
    if shown is not None:
        disallowed = [] if shown in ALLOWED_QUERY_SCHEMAS else [shown]
    else:
        disallowed = tables_outside_schemas(tree, snapshot, ALLOWED_QUERY_SCHEMAS)
    if disallowed:
        raise UserError(
            "Queries are limited to these schemas: "
            f"{', '.join(sorted(ALLOWED_QUERY_SCHEMAS))}.",
            code=code,
            # State the RULE, not a sample of the complement. An earlier hint
            # enumerated refused schemas — a few of roughly ten — which reads as
            # exhaustive and leaves an agent no reason to expect `sqlmesh__core.…`
            # or `main` to be refused. Physical table names are discoverable via
            # SHOW ALL TABLES, so that gap was reachable in practice.
            #
            # Discovery guidance is surface-qualified; see SCHEMA_DISCOVERY_HINT.
            hint=(
                "Those declare which columns hold account identifiers, which is "
                "what makes masking sound; every other schema is internal and "
                f"declares nothing. {SCHEMA_DISCOVERY_HINT}"
            ),
            details={"disallowed": sorted(set(disallowed))},
        )


# The DuckDB binder/catalog message has up to three parts: an identifier-
# bearing first line ('Referenced column "x" not found', 'Could not find key
# "y" in struct'), an optional candidate-enumeration clause ('Candidate
# bindings: "a", "b"', 'Candidate Entries: "c"', 'Candidate functions: ...'),
# and a `LINE n:` tail that echoes the query VERBATIM, literal values
# included. Dropping the tail removes the query-echo leak the blanket
# suppression was protecting against.
#
# The first line is not risk-free on its own: DuckDB echoes whatever
# identifier the CALLER wrote, verbatim, including a quoted string naming no
# real column — `SELECT "4111 1111 1111 1111" FROM core.fct_transactions`
# puts that exact text in the head, not just names `sql_schema` already
# publishes. That is a round-trip of the caller's own text, not a disclosure,
# so it passes through as written. A CatalogException's first line can also
# carry a `Did you mean "x"?` suggestion DuckDB derived from its own catalog
# (a table or function name) — not caller-authored, but not row data either,
# and no more than `SHOW ALL TABLES` already discloses (see
# `test_show_all_tables_exposes_internal_shape_but_no_values`).
#
# The candidate-enumeration clause is where a STORED ROW VALUE can leak.
# DuckDB derives PIVOT/UNPIVOT output column names, and SUMMARIZE/struct-key
# names, from actual row data — a routing number's digit prefix becomes a
# PIVOT column name, a merchant name becomes a struct key — and when a query
# references a name that's a near-miss for one of those, DuckDB's "did you
# mean" suggester lists the real ones it has, verbatim, in this clause. This
# is unlike the first line: it is DuckDB's own enumeration, not an echo of
# what the caller typed, and it can name text no CALLER ever wrote. There is
# no reusable syntactic detector for "this query used a construct that derives
# names from row data" — PIVOT/UNPIVOT/SUMMARIZE/struct access are unrelated
# grammar productions, and a new one could ship in any DuckDB release — so
# rather than enumerate constructs (which rots the moment DuckDB adds one),
# this drops the clause structurally: whatever marker introduces it. A survey
# across unknown column/table/function/schema, near-misses against PIVOT and
# struct-key output, ambiguous references, and malformed GROUP BY/LIMIT/regex
# found the row-derived text always behind this marker and never on the first
# line — see `test_binder_error_head_without_a_line_marker_can_carry_caller_text`
# and the PIVOT/struct-key tests beside it for the pinned cases.
_LINE_ECHO = re.compile(r"^LINE \d+:", re.MULTILINE)
_CANDIDATE_ENUMERATION = re.compile(r"Candidate \w+:")


def _binder_error_head(exc: Exception) -> str | None:
    """The identifier-bearing head of a DuckDB catalog/binder message.

    Truncates at whichever of the `LINE n:` query echo or the
    candidate-enumeration clause (`Candidate bindings:`, `Candidate Entries:`,
    `Candidate functions:`) comes first — both can follow the first line, in
    either order depending on the error shape, and either can carry text this
    primitive must not thread through (see the module comment above).
    """
    text = str(exc)
    cutoffs = [
        m.start()
        for m in (_LINE_ECHO.search(text), _CANDIDATE_ENUMERATION.search(text))
        if m is not None
    ]
    if cutoffs:
        text = text[: min(cutoffs)]
    return text.strip() or None


# DuckDB BinderException heads for a missing column: a bare or qualified
# reference (`Table "t"` or, for a derived table, `Values list "t"`), a
# `* EXCLUDE`/`* REPLACE` entry, or a `COLUMNS('re')` that matches nothing.
# Other binder errors (bad LIMIT, GROUP BY position, missing alias) stay on
# `sql_unknown_table`.
_MISSING_COLUMN = re.compile(
    r'^Binder Error: (?:Referenced column ".*?" not found|'
    r".*? does not have a column named|"
    r'Column ".*?" in (?:EXCLUDE|REPLACE) list not found|'
    r"No matching columns found)"
)

# sqlglot's qualify step rejects a qualified reference to a column its known
# source lacks (`t.nope`, a derived table's `t.nope`, `USING (nope)`) before
# DuckDB sees the query; these are its only two column-miss messages.
_QUALIFY_MISSING_COLUMN = re.compile(r"^(?:Unknown column|Cannot automatically join): ")


def is_missing_column(exc: Exception) -> bool:
    """Whether a bind failure names a missing column rather than a table."""
    if isinstance(exc, duckdb.BinderException):
        return _MISSING_COLUMN.match(str(exc)) is not None
    if isinstance(exc, SqlSchemaError):
        return _QUALIFY_MISSING_COLUMN.match(str(exc)) is not None
    return False


def _refuse_pdf_rows() -> None:
    raise UserError(
        "This query reads rows stored from a PDF, which need consent on this surface.",
        code=error_codes.PRIVACY_PDF_CONSENT_REQUIRED,
    )


def allow_pdf_rows() -> None:
    """The gate for a surface whose output stays with the person running it."""


def _withhold_pdf_columns(
    records: list[dict[str, Any]], pdf_row_gate: Callable[[], None]
) -> None:
    """Empty the PDF tables' column lists in a catalog listing, if the gate refuses.

    ``SHOW ALL TABLES`` names no table, so the gate on the statement never sees
    the PDF views whose columns it lists. The rest of the listing stays readable.
    """
    listed = [
        record
        for record in records
        if "column_names" in record
        and is_pdf_seed_table(str(record.get("schema")), str(record.get("name")))
    ]
    if not listed:
        return
    try:
        pdf_row_gate()
    except UserError:
        for record in listed:
            record["column_names"] = []
            record["column_types"] = []


def _pdf_text_allowed(
    tables: set[tuple[str, str]],
    snapshot: SchemaSnapshot,
    pdf_row_gate: Callable[[], None],
) -> bool:
    """Whether saved PDF layout text may show; a refusal masks only that text."""
    if not any(
        key[:2] in tables and column_class(key) is DataClass.PDF_STATEMENT_TEXT
        for key in snapshot.columns
    ):
        return False
    try:
        pdf_row_gate()
    except UserError:
        return False
    return True


def query_read_classes(db: Database, sql: str) -> frozenset[DataClass]:
    """Bound remote input permissions even when the projection is only a count."""
    try:
        tree = parse_cached(sql)
        if is_data_query(tree):
            snapshot = get_current_schema_snapshot(db)
            read = input_columns(tree, expand_star(tree, snapshot), snapshot)
            if read is not None:
                return frozenset(column_class(key) or FAIL_CLOSED_CLASS for key in read)
    except (SqlParseError, SqlSchemaError, AssertionError):
        # As for query_read_tier, sqlglot may assert on unsupported scopes.
        pass
    return frozenset({FAIL_CLOSED_CLASS})


def query_read_tier(db: Database, sql: str) -> Tier:
    """The highest tier of every column ``sql`` reads; CRITICAL when unknowable."""
    try:
        tree = parse_cached(sql)
        if is_metadata_query(tree):
            return Tier.LOW
        if not is_data_query(tree):
            return Tier.CRITICAL
        snapshot = get_current_schema_snapshot(db)
        return input_tier(tree, expand_star(tree, snapshot), snapshot)
    # sqlglot asserts, rather than raises, on shapes qualify() cannot scope.
    except (SqlParseError, SqlSchemaError, AssertionError):
        return Tier.CRITICAL


def display_classes(
    db: Database, query: str, columns: Sequence[str]
) -> dict[str, DataClass]:
    """The class of each result column, for choosing how a terminal prints it.

    Never for masking: the views already did that, and lineage can miss a column.
    """
    snapshot = get_current_schema_snapshot(db)
    try:
        tree = parse_cached(query)
        if not is_data_query(tree):
            return {}
        classes = resolve_output_classes(expand_star(tree, snapshot), snapshot, query)
    # DuckDB already accepted the query, so this can only cost the formatting.
    except (SqlParseError, SqlSchemaError, AssertionError):
        return {}
    if len(classes) == len(columns):
        # DuckDB and sqlglot name an unaliased expression differently.
        return dict(zip(columns, classes.values(), strict=True))
    return {name: classes[name] for name in columns if name in classes}


def _columns_read(
    tree: exp.Expr, expanded: exp.Expr, snapshot: SchemaSnapshot
) -> set[tuple[str, str, str]]:
    """The columns a query reads, or every column of its tables if unknowable."""
    read = input_columns(tree, expanded, snapshot)
    if read is not None:
        return read
    tables = tables_in_scope(tree, snapshot)
    return {key for key in snapshot.columns if key[:2] in tables}


@dataclass(frozen=True)
class MaskedQuery:
    """What one data query reads, and the masked views it must run against."""

    views: Mapping[tuple[str, str], Mapping[str, DataClass]]
    classes: Mapping[tuple[str, str, str], DataClass]
    """The class of every column the query reads, filters included."""

    @property
    def classes_read(self) -> frozenset[DataClass]:
        """The classes alone, for the envelope and audit."""
        return frozenset(self.classes.values())

    @property
    def stand_ins(self) -> tuple[str, ...]:
        """``schema.table.column`` for each one that reads as a stand-in."""
        return tuple(
            ".".join(key)
            for key, data_class in self.classes.items()
            if is_stand_in(key[2], data_class)
        )

    @property
    def failure_hint(self) -> str | None:
        """Why a cast may fail. Column names only, never a value."""
        hidden = [
            ".".join(key)
            for key, data_class in self.classes.items()
            if data_class.tier is Tier.CRITICAL
        ]
        if not hidden:
            return None
        return (
            f"{', '.join(hidden)} read as stand-ins, so a "
            "cast or JSON lookup on them fails."
        )

    def applied(self, db: Database) -> AbstractContextManager[None]:
        """Bind table names to the masked views inside the block."""
        return masked_views(db, self.views, schemas=ALLOWED_QUERY_SCHEMAS)


def refuse_aliased_unpivot(tree: exp.Expr) -> None:
    """Refuse a shape sqlglot logs the SQL of, then asserts on, in qualify()."""
    for subquery in tree.find_all(exp.Subquery):
        source = subquery.unnest()
        if subquery.alias and isinstance(source, exp.Pivot) and source.unpivot:
            raise UserError(
                "Aliased standalone UNPIVOT queries are unsupported.",
                code=error_codes.SQL_INVALID_QUERY,
            )


def mask_query(
    tree: exp.Expr,
    expanded: exp.Expr,
    snapshot: SchemaSnapshot,
    *,
    pdf_text_allowed: bool = False,
) -> MaskedQuery:
    """Plan the views for a query that ``refuse_disallowed_schemas`` accepted."""
    views = {
        key: table_classes(*key, snapshot, pdf_text_allowed=pdf_text_allowed)
        for key in sorted(tables_in_scope(tree, snapshot))
        if key[0] in ALLOWED_QUERY_SCHEMAS
    }
    return MaskedQuery(
        views=views,
        classes={
            key: views[key[:2]][key[2]]
            for key in sorted(_columns_read(tree, expanded, snapshot))
            if key[:2] in views
        },
    )


def execute_sql_query(
    db: Database,
    query: str,
    *,
    max_rows: int,
    pdf_row_gate: Callable[[], None] = _refuse_pdf_rows,
    read_gate: Callable[[Database, str], None] | None = None,
) -> SqlQueryResult:
    """Run a read-only SQL query with full privacy enforcement.

    Pipeline: read-only gate → parse → metadata-or-data routing → allowlisted
    schema gate (BOTH branches) → (data only: execute against masked views).
    Returns the rows plus the classes and tier of the columns the query read.

    Args:
        db: An open (read-only) database connection.
        query: The SQL query to execute.
        max_rows: Row cap; one extra row is fetched to detect truncation.
        pdf_row_gate: Raises to refuse PDF content. Called when the query names a
            ``raw.pdf_*`` table, which it then refuses, and when a table holds
            saved PDF layout text, which then stays masked. Refuses by default,
            so a new surface has to choose.
        read_gate: Raises to refuse a data query before it runs, from what it
            reads (remote-consent-gate.md). Surfaces that stay local pass none.

    Raises:
        UserError: On a rejected, unparseable, out-of-scope, unknown-table, or
            failed query. The ``code`` is one of the ``error_codes.SQL_*``
            values so both surfaces classify failures identically.
    """
    error = validate_read_only_query(query)
    if error:
        raise UserError(error, code=error_codes.SQL_INVALID_QUERY)

    try:
        tree = parse_cached(query)
    except SqlParseError as e:
        raise UserError(
            "Could not parse SQL.",
            code=error_codes.SQL_INVALID_QUERY,
            details={"detail": str(e)},
        ) from e

    # Everything below stays inside this handler, including the snapshot fetch
    # and the whole metadata branch. A raw duckdb.Error escaping here would
    # reach the CLI as an unhandled traceback (handle_cli_errors passes types it
    # doesn't recognize straight through) carrying DuckDB's message, which can
    # quote the query verbatim — the exact leak the `str(e)` note below guards.
    masked: MaskedQuery | None = None
    try:
        snapshot = get_current_schema_snapshot(db)

        # DESCRIBE/SHOW return schema text, not row data — run them directly at
        # LOW; the lineage gate applies only to data queries.
        # Route on the positive metadata test, never on `not is_data_query`:
        # this branch executes its string unclassified, so anything neither
        # recognizably data nor recognizably metadata must be refused, not run.
        if not is_data_query(tree):
            if not is_metadata_query(tree):
                if isinstance(tree, exp.Describe):
                    raise UserError(
                        "DESCRIBE takes a table name, not a query.",
                        code=error_codes.SQL_INVALID_QUERY,
                        hint=(
                            "Use DESCRIBE <schema>.<table>. To see a query's "
                            "columns, run the query itself with LIMIT 1."
                        ),
                    )
                raise UserError(
                    "Only SELECT queries and DESCRIBE/SHOW are supported.",
                    code=error_codes.SQL_INVALID_QUERY,
                )
            # The SCHEMA gate binds this path too. Lineage does not — metadata
            # rows carry no classified column — but "which schemas may I be
            # asked about" is a question about the TARGET, not about the
            # answer's shape, and an admitted DESCRIBE names its target as an
            # ordinary table node. Skipping the gate here let `DESCRIBE raw.x` describe
            # a table `SELECT ... FROM raw.x` refuses, so the same secret had a
            # gated spelling and an ungated one.
            refuse_disallowed_schemas(tree, snapshot)
            # A PDF view's column names are the document's own table headers.
            if reads_pdf_seeds(tree, snapshot):
                pdf_row_gate()
            columns, rows, truncated = _fetch_metadata(db, query, max_rows)
            records = [dict(zip(columns, row, strict=False)) for row in rows]
            _withhold_pdf_columns(records, pdf_row_gate)
            return SqlQueryResult(
                records=records,
                columns=columns,
                classes_read=frozenset(),
                total_count=max_rows + 1 if truncated else len(records),
                truncated=truncated,
                is_metadata=True,
            )

        from moneybin.investments.freshness import require_current_query

        refuse_aliased_unpivot(tree)
        require_current_query(db, query)
        qtree = expand_star(tree, snapshot)
        refuse_disallowed_schemas(qtree, snapshot)
        if read_gate is not None:
            read_gate(db, query)
        if reads_pdf_seeds(tree, snapshot):
            pdf_row_gate()
        masked = mask_query(
            tree,
            qtree,
            snapshot,
            pdf_text_allowed=_pdf_text_allowed(
                tables_in_scope(tree, snapshot), snapshot, pdf_row_gate
            ),
        )
        with masked.applied(db):
            columns, rows, truncated = _fetch(db, query, max_rows)
    # SqlSchemaError comes from the lineage qualify step; CatalogException from
    # DuckDB at execute time for an unknown TABLE; BinderException from DuckDB
    # at execute time for an unknown COLUMN (CatalogException is tables only —
    # a column DuckDB cannot bind previously fell through to the generic
    # handler below and returned "Query execution failed." with no name). All
    # three mean "table/column doesn't exist". (Parsing happens above at
    # parse_cached, outside this block, so SqlParseError can't surface here.)
    except (SqlSchemaError, duckdb.CatalogException, duckdb.BinderException) as e:
        if (unbuilt := unbuilt_read_error(db, e)) is not None:
            raise unbuilt from e
        # `hint` below is where the head described above (module comment,
        # `_LINE_ECHO`, `_CANDIDATE_ENUMERATION`) reaches the caller — not
        # just identifiers, caller-authored STRING LITERALS too. It reaches
        # the MCP error envelope and the CLI console (stderr) — never the log
        # file, which `handle_cli_errors` (cli/utils.py) echoes deliberately
        # to keep it out of. `str(e)` and the log line right below never
        # carry it either; that line names only the exception TYPE.
        #
        # A binder or catalog error is raised BEFORE execution, so it is NOT
        # true that its message can only quote text the CALLER typed: DuckDB
        # derives PIVOT/UNPIVOT/SUMMARIZE output column names and struct keys
        # from STORED ROW VALUES, and a near-miss reference to one makes
        # DuckDB's own suggester name the real ones in a candidate-enumeration
        # clause — that clause is what `_CANDIDATE_ENUMERATION` strips. What
        # survives after both truncations is the first line, which in every
        # shape probed quotes only the caller's own reference (plus, for a
        # CatalogException, a same-catalog `Did you mean` name — see the
        # module comment). `duckdb.ConversionException` is the case that
        # still can't be threaded at all: it fires evaluating a row at fetch
        # time, so its FIRST LINE quotes the offending stored value directly,
        # with no marker to truncate at — why that family stays in the
        # silent, no-hint bucket below instead of being threaded here.
        logger.warning(
            f"sql_query unknown table/column: {type(e).__name__} "
            f"(sql sha256={sql_digest(query)})"
        )
        raise UserError(
            "Query could not be bound to the schema.",
            code=error_codes.SQL_UNKNOWN_COLUMN
            if is_missing_column(e)
            else error_codes.SQL_UNKNOWN_TABLE,
            # `sql_unknown_table` is still the catch-all for every other binder
            # or catalog rejection (negative LIMIT/OFFSET, an out-of-range
            # GROUP BY term, ...); only a missing column gets its own code.
            #
            # SqlSchemaError gets no hint. Its messages are safe today only as
            # a side effect of `_qualified` in sql_lineage.py calling
            # `qualify(..., validate_qualify_columns=False)` — a flag chosen
            # for fallback behavior ("don't raise on unresolved"), not for
            # message safety. Flip it and sqlglot's OptimizeError starts
            # embedding the raw query with no `LINE n:` marker for
            # `_binder_error_head` to split on, silently piping the query into
            # this hint. DuckDB's own CatalogException/BinderException don't
            # depend on that flag, so only they get the identifier thread.
            hint=_binder_error_head(e) if isinstance(e, duckdb.Error) else None,
        ) from e
    except duckdb.Error as e:
        # No detail: ConversionException and friends quote the offending VALUE
        # in the head itself, so there is no safe substring to thread.
        logger.warning(
            f"sql_query execution error: {type(e).__name__} "
            f"(sql sha256={sql_digest(query)})"
        )
        raise UserError(
            "Query execution failed.",
            code=error_codes.SQL_QUERY_ERROR,
            hint=masked.failure_hint if masked is not None else None,
        ) from e

    records = [
        {
            column: _format_wall_times(value)
            for column, value in zip(columns, row, strict=False)
        }
        for row in rows
    ]
    return SqlQueryResult(
        records=records,
        columns=columns,
        classes_read=masked.classes_read,
        # total_count > returned makes has_more true downstream. We don't pay
        # for an exact COUNT(*); +1 signals "at least one more row".
        total_count=max_rows + 1 if truncated else len(records),
        truncated=truncated,
        reads_stand_ins=bool(masked.stand_ins),
    )


def _format_wall_times(value: Any) -> Any:
    """Keep computed SQL wall times out of strict instant presentation paths."""
    if isinstance(value, datetime) and value.utcoffset() is None:
        # DuckDB also returns TIMESTAMPTZ infinities as naive min/max sentinels;
        # retain their existing strict refusal instead of inventing finite times.
        if value in (datetime.min, datetime.max):
            return value
        return value.isoformat(timespec="microseconds")
    if isinstance(value, list):
        return [_format_wall_times(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_format_wall_times(item) for item in value)
    if isinstance(value, dict):
        return {key: _format_wall_times(item) for key, item in value.items()}
    return value


def _fetch_metadata(
    db: Database, query: str, max_rows: int
) -> tuple[list[str], list[Any], bool]:
    """Execute a metadata statement (DESCRIBE/SHOW) at LOW.

    Wraps DuckDB errors in a UserError so the metadata path classifies
    failures the same way the data path does.
    """
    try:
        return _fetch(db, query, max_rows)
    # See execute_sql_query: DuckDB raises BinderException for an unknown
    # COLUMN and CatalogException for an unknown TABLE; both get the same
    # named-identifier treatment here as the data path. A plain-table DESCRIBE
    # binds no column, so only the catalog half is reachable today.
    except (duckdb.CatalogException, duckdb.BinderException) as e:
        if (unbuilt := unbuilt_read_error(db, e)) is not None:
            raise unbuilt from e
        logger.warning(
            f"sql_query metadata unknown table/column: {type(e).__name__} "
            f"(sql sha256={sql_digest(query)})"
        )
        raise UserError(
            "Query could not be bound to the schema.",
            code=error_codes.SQL_UNKNOWN_COLUMN
            if is_missing_column(e)
            else error_codes.SQL_UNKNOWN_TABLE,
            hint=_binder_error_head(e),
        ) from e
    except duckdb.Error as e:
        # See execute_sql_query: keep str(e) out of both the envelope and the log.
        logger.warning(
            f"sql_query metadata error: {type(e).__name__} "
            f"(sql sha256={sql_digest(query)})"
        )
        raise UserError(
            "Query execution failed.",
            code=error_codes.SQL_QUERY_ERROR,
        ) from e
