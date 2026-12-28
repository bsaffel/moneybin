"""Check a user-created report's SQL, and plan how it runs.

R2 of ``docs/specs/reports-dynamic.md``: saving requires a name and a
row-returning read-only SELECT over the permitted schemas. Nothing about privacy
is asked of the author or stored: a saved report runs against the same masked
views as ``sql_query``, so its SQL never sees a full account number.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any, Final

import duckdb
from sqlglot import exp

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.privacy.sql_lineage import (
    FAIL_CLOSED_CLASS,
    PLACEHOLDER_NODES,
    SchemaSnapshot,
    SqlParseError,
    SqlSchemaError,
    expand_star,
    get_current_schema_snapshot,
    is_data_query,
    parse_cached,
    placeholder_name,
    tables_in_scope,
)
from moneybin.privacy.sql_query import (
    MaskedQuery,
    display_classes,
    is_missing_column,
    mask_query,
    refuse_aliased_unpivot,
    refuse_disallowed_schemas,
    validate_read_only_query,
)
from moneybin.privacy.taxonomy import DataClass
from moneybin.reports._framework.contract import ParamSpec
from moneybin.sql_digest import sql_digest

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class _ParamType:
    """One declarable parameter type and the value the DESCRIBE probe binds."""

    python: type
    sentinel: object


# The declarable parameter types. An allowlist, not a free-text type name: the
# token reaches a DuckDB binding, and the sentinel below is what resolves an
# overloaded builtin's candidate set.
_PARAM_TYPES: Final[dict[str, _ParamType]] = {
    "str": _ParamType(str, ""),
    "int": _ParamType(int, 0),
    "float": _ParamType(float, 0.0),
    "bool": _ParamType(bool, False),
    "date": _ParamType(date, date(1970, 1, 1)),
    "decimal": _ParamType(Decimal, Decimal(0)),
}

# Exact-type reverse map. Keyed on type identity because ``bool`` subclasses
# ``int`` — an isinstance walk would render a boolean parameter as "int".
_PARAM_TOKENS: Final[dict[type, str]] = {
    spec.python: token for token, spec in _PARAM_TYPES.items()
}


def annotation_of(token: str) -> type:
    """Resolve a stored ``annotation`` token to its Python type."""
    declared = _PARAM_TYPES.get(token)
    if declared is None:
        raise UserError(
            f"Unsupported parameter type {token!r}.",
            code=error_codes.REPORT_PARAMETER_INVALID_TYPE,
            hint=f"Declare one of: {', '.join(sorted(_PARAM_TYPES))}.",
        )
    return declared.python


def type_sentinel(annotation: Any) -> object:
    """A typed stand-in value of ``annotation``'s type, carrying no meaning.

    The same table the ``DESCRIBE`` probe binds, reused by the verify surface so
    parameter *validation* can still run over a report whose required values the
    caller did not supply. It is never rendered into SQL and never executed.
    """
    return _PARAM_TYPES[token_of(annotation)].sentinel


def json_scalar(value: Any) -> Any:
    """Render a declared default as a JSON scalar the ``params`` column can hold.

    Two of the six declarable types coerce to Python objects ``json.dumps``
    refuses outright, and a ``TypeError`` there reaches the user as a bare
    traceback — ``classify_user_error`` does not classify it. Storing ISO text
    keeps the column JSON while :func:`typed_value` keeps the declared type
    authoritative on the way back.
    """
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    return value


def typed_value(value: Any, annotation: Any) -> Any:
    """Read a JSON scalar back as a declared type JSON cannot represent.

    ``date`` and ``decimal`` are declarable but have no JSON form, so both the
    stored ``params`` column and an MCP ``parameters`` object carry text where the
    report declared an object. Without this, those two types are CLI-only: the
    CLI's own binder builds real objects from ``--param`` strings, while every
    JSON caller is refused by the shared type check.

    A value that is already the declared type, or cannot be read as one, is
    returned untouched — so the caller's own type error is what the user sees
    rather than one raised from here.
    """
    try:
        if annotation is date and isinstance(value, str):
            return date.fromisoformat(value)
        if annotation is Decimal:
            # `bool` subclasses `int`, and `Decimal(True)` is 1 — a boolean here
            # is a type mistake, not a decimal, so leave it for the type check.
            if isinstance(value, str) or type(value) is int:
                return Decimal(value)
            if type(value) is float:
                # Through `str` so a JSON `0.1` becomes Decimal("0.1") rather
                # than the binary expansion `Decimal(0.1)` would produce.
                return Decimal(str(value))
    except (ValueError, ArithmeticError):
        return value
    return value


def token_of(annotation: Any) -> str:
    """Render a parameter's Python type as its stored ``annotation`` token."""
    token = _PARAM_TOKENS.get(annotation)
    if token is None:
        raise UserError(
            f"Unsupported parameter type {getattr(annotation, '__name__', annotation)!r}.",
            code=error_codes.REPORT_PARAMETER_INVALID_TYPE,
            hint=f"Declare one of: {', '.join(sorted(_PARAM_TYPES))}.",
        )
    return token


def plan_saved_query(db: Database, query_sql: str) -> MaskedQuery:
    """The masked views ``query_sql`` must run against, after every refusal.

    Asked again on each run, not only at save: the views are chosen from the
    live schema, and a row can hold SQL written before a rule existed.

    Raises:
        UserError: if the query is not a row-returning read-only SELECT over the
            permitted schemas.
        SqlSchemaError: if it names a table or column that does not exist.
    """
    tree = _parsed(query_sql)
    refuse_aliased_unpivot(tree)
    snapshot = get_current_schema_snapshot(db)
    expanded = expand_star(tree, snapshot)
    refuse_disallowed_schemas(
        expanded, snapshot, code=error_codes.REPORT_QUERY_SCHEMA_NOT_ALLOWED
    )
    return mask_query(tree, expanded, snapshot)


def check_saved_query(
    db: Database, *, query_sql: str, params: Sequence[ParamSpec] = ()
) -> tuple[str, ...]:
    """Refuse SQL that could not run as a report; name the columns it sees hidden.

    Raises:
        UserError: for anything :func:`plan_saved_query` refuses, an unknown
            table or column, a parameter declared twice or never used, or result
            columns that repeat a name or cannot be described.
    """
    _refuse_duplicate_parameters(params)
    try:
        masked = plan_saved_query(db, query_sql)
    except SqlSchemaError as e:
        # Type and digest only: the statement being saved is user-authored text
        # that may hold an inline merchant name, and sqlglot quotes what it
        # failed on. `sql_digest` carries the full reasoning.
        logger.warning(
            f"user report save: unknown table/column: {type(e).__name__} "
            f"(sql sha256={sql_digest(query_sql)})"
        )
        raise UserError(
            "Unknown table or column.",
            code=error_codes.SQL_UNKNOWN_COLUMN
            if is_missing_column(e)
            else error_codes.SQL_UNKNOWN_TABLE,
        ) from e
    _refuse_unused_parameters(params, query_sql)
    _describe_result_columns(db, query_sql, params, masked)
    return masked.stand_ins


def saved_columns(
    db: Database, *, query_sql: str, params: Sequence[ParamSpec] = ()
) -> dict[str, DataClass]:
    """Each result column and the class of what it holds, from the live schema.

    For reading and formatting only. ``UNRESOLVED`` here means the value could
    not be traced to one kind of data, not that it is masked.
    """
    try:
        columns = _describe_result_columns(
            db, query_sql, params, plan_saved_query(db, query_sql)
        )
    except SqlSchemaError as e:
        raise UserError(
            "The query names a table or column that no longer exists.",
            code=error_codes.REPORT_QUERY_UNRESOLVABLE,
        ) from e
    return column_classes(db, query_sql, columns)


def column_classes(
    db: Database, query_sql: str, columns: Sequence[str]
) -> dict[str, DataClass]:
    """:func:`display_classes`, with every column answered for."""
    traced = display_classes(db, query_sql, columns)
    return {name: traced.get(name, FAIL_CLOSED_CLASS) for name in columns}


def read_tables(
    db: Database, query_sql: str, *, snapshot: SchemaSnapshot | None = None
) -> tuple[str, ...]:
    """Sorted ``schema.table`` names ``query_sql`` reads.

    Feeds a dynamic report's ``semantics.provenance``, which is what the export
    receipt's ``lineage`` carries — the only place a query-time report's read set
    appears, since its manifest ``source`` is ``null``.

    A schema-qualified table that no longer exists is still named: the PDF
    consent gate reads this list, and a dropped view must not open it.
    """
    tree = parse_cached(query_sql)
    if snapshot is None:
        snapshot = get_current_schema_snapshot(db)
    read = {f"{schema}.{table}" for schema, table in tables_in_scope(tree, snapshot)}
    known = {name.lower() for name in read}
    for table in tree.find_all(exp.Table):
        name = f"{table.db}.{table.name}"
        if table.db and name.lower() not in known:
            read.add(name)
    return tuple(sorted(read))


def _parsed(query_sql: str) -> exp.Expr:
    """Parse one read-only, row-returning SELECT, or refuse."""
    error = validate_read_only_query(query_sql)
    if error:
        raise UserError(error, code=error_codes.REPORT_QUERY_INVALID)

    try:
        tree = parse_cached(query_sql)
    except SqlParseError as e:
        raise UserError(
            "Could not parse SQL.",
            code=error_codes.REPORT_QUERY_INVALID,
            details={"detail": str(e)},
        ) from e

    # `validate_read_only_query` also admits DESCRIBE/SHOW, which return schema
    # text rather than rows of data.
    if not is_data_query(tree):
        raise UserError(
            "A saved report must be a row-returning SELECT.",
            code=error_codes.REPORT_QUERY_INVALID,
            hint="DESCRIBE, SHOW, PRAGMA, and EXPLAIN return no rows of data.",
        )
    return tree


def _refuse_duplicate_parameters(params: Sequence[ParamSpec]) -> None:
    """Refuse one parameter name declared twice.

    ``params`` stores both entries, and ``_parameter_schema`` walks that list,
    appending the name to ``required`` from a required entry and then overwriting
    ``properties[name]`` from a later defaulted one. The catalog publishes a parameter that is required and also
    carries a default, under ``additionalProperties: false``, so a caller
    trusting the published default is rejected for omitting it. Two declarations
    cannot both be honoured; neither is guessed at.

    First because a declaration list contradicting itself is
    answerable without the query, the schema snapshot, or a DuckDB round trip.
    """
    names = [parameter.name for parameter in params]
    repeated = sorted({name for name in names if names.count(name) > 1})
    if repeated:
        # Names go in `details`, not the message: a declaration name is the
        # author's own text, and a message travels further than the caller.
        raise UserError(
            "A parameter name is declared more than once.",
            code=error_codes.REPORT_PARAMETER_DUPLICATE,
            hint="Declare each parameter once; one name carries one type and default.",
            details={"parameters": repeated},
        )


def _refuse_unused_parameters(params: Sequence[ParamSpec], query_sql: str) -> None:
    """Refuse a declared parameter the SQL never references.

    DuckDB rejects an excess named binding outright (``Parameter argument/count
    mismatch, identifiers of the excess parameters: …``), so a declared-but-unused
    parameter cannot be described *or* run. Named here rather than left to
    :func:`_describe_result_columns`'s ``duckdb.Error`` handler, whose message —
    "every column must exist, and each parameter's declared type must fit every
    position it is used in" — is false for this case and sends the author
    hunting a column and a type that are both fine.
    """
    used = {
        placeholder_name(node)
        for node in parse_cached(query_sql).find_all(*PLACEHOLDER_NODES)
    }
    unused = [parameter.name for parameter in params if parameter.name not in used]
    if unused:
        raise UserError(
            "The query never references a declared parameter.",
            code=error_codes.REPORT_QUERY_INVALID,
            hint="Reference each declared parameter as $name, or drop the declaration.",
            details={"parameters": unused},
        )


def _describe_result_columns(
    db: Database, query_sql: str, params: Sequence[ParamSpec], masked: MaskedQuery
) -> list[str]:
    """DuckDB's result column names for ``query_sql``, reading no rows.

    Runs under the masked views, so names and types are the ones a run returns.
    Each placeholder is bound to a typed sentinel: a bare NULL raises
    ``BinderException`` on the ``date_part``/``date_trunc``/``extract`` family,
    and ``CAST(NULL AS <t>)`` in its place would rename an unaliased projection.
    """
    bindings = {
        parameter.name: _PARAM_TYPES[token_of(parameter.annotation)].sentinel
        for parameter in params
    }
    try:
        # Security: `query_sql` passed `validate_read_only_query` and is
        # intentionally user SQL that cannot be parameterized. DESCRIBE reads the
        # projection's schema and returns no rows from it.
        with masked.applied(db):
            rows = db.execute(f"DESCRIBE {query_sql}", bindings).fetchall()
    except duckdb.Error as e:
        # DuckDB's binder error echoes the statement it bound, so only its type
        # and the digest may be logged — see `sql_digest`.
        logger.warning(
            "user report: could not describe result columns: "
            f"{type(e).__name__} (sql sha256={sql_digest(query_sql)})"
        )
        # The declarations move to `details` for the same reason the warning above
        # logs only a digest: a parameter name is author-chosen text. The type is usually the culprit here, so it
        # travels with the name rather than being dropped.
        raise UserError(
            "Could not resolve the report's result columns. Every column must "
            "exist, and each parameter's declared type must fit every position "
            "it is used in.",
            code=error_codes.REPORT_QUERY_UNRESOLVABLE,
            details={
                "parameters": [parameter.name for parameter in params],
                "declared": ", ".join(
                    f"${parameter.name}: {token_of(parameter.annotation)}"
                    for parameter in params
                ),
            },
        ) from e

    columns = [str(row[0]) for row in rows]
    duplicates = sorted({name for name in columns if columns.count(name) > 1})
    if duplicates:
        # Rows are built as name-to-value maps, where a repeated name loses one.
        raise UserError(
            "Result column names must be unique; at least one repeats.",
            code=error_codes.REPORT_QUERY_COLUMN_DUPLICATE,
            hint="Alias each projection distinctly.",
            details={"columns": duplicates},
        )
    return columns
