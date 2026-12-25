"""In-memory views that hide account numbers before a query runs.

``sql_query`` runs caller-written SQL. Instead of working out which parts of an
answer could hold an account number, it runs the query against these views, where
a declared column is already masked: no spelling of a query can reach a value it
never sees. Contract: docs/specs/privacy-data-classification.md, "SQL surface".

The views live in the connection's ``memory`` catalog under the same schema
names, so ``core.dim_accounts`` binds to the view while ``memory`` is the current
catalog. Naming the real catalog (``moneybin.core.dim_accounts``) would go around
them, which is why the caller must refuse catalog-qualified names first.
"""

from __future__ import annotations

import logging
import secrets
from collections.abc import Collection, Generator, Mapping
from contextlib import contextmanager
from typing import Final

import duckdb
from sqlglot import exp

from moneybin.database import Database
from moneybin.privacy.redaction import MaskStrength, mask_strength
from moneybin.privacy.sql_lineage import (
    FAIL_CLOSED_CLASS,
    SchemaSnapshot,
    column_class,
)
from moneybin.privacy.taxonomy import DataClass

logger = logging.getLogger(__name__)

# Random per process and never shown, so a stand-in cannot confirm a guess.
_SALT: Final = secrets.token_hex(16)

# Columns built to hold a last four, which every surface already shows.
_LAST_FOUR_COLUMNS: Final = frozenset({"last_four", "mask"})

_MEMORY: Final = "memory"

# The views read the salt from here rather than spelling it out, because
# pg_get_viewdef() shows a view's text. The caller's schema gate refuses it.
_SALT_SCHEMA: Final = "stand_in"
_SALT_QUERY: Final = f"(SELECT salt FROM {_MEMORY}.{_SALT_SCHEMA}.salt)"  # noqa: S608  # constants only


def _quote(name: str) -> str:
    return exp.to_identifier(name, quoted=True).sql("duckdb")


def _relation(catalog: str, schema: str, table: str) -> str:
    return ".".join(_quote(part) for part in (catalog, schema, table))


def is_stand_in(column: str, data_class: DataClass) -> bool:
    """Whether the views show ``column`` as a stand-in for a real identifier."""
    return (
        mask_strength(data_class) is not MaskStrength.PASSTHROUGH
        and column.lower() not in _LAST_FOUR_COLUMNS
    )


def _masked_expression(column: str, data_class: DataClass) -> str | None:
    """SQL that replaces ``column``, or None when it shows as stored."""
    strength = mask_strength(data_class)
    if strength is MaskStrength.PASSTHROUGH:
        return None
    name = _quote(column)
    text = f"CAST({name} AS VARCHAR)"
    if not is_stand_in(column, data_class):
        # Bounded here, not trusted: a longer value still shows only its tail.
        return f"right({text}, 4)"
    # The suffix keeps different values apart in a GROUP BY or JOIN; one shared
    # mask would merge them and answer wrongly without an error. Eight hex digits
    # are plenty: a profile holds far too few identifiers to collide.
    suffix = f"'~' || left(sha256({_SALT_QUERY} || {text}), 8)"
    if strength is MaskStrength.WHOLE:
        return f"'*****' || {suffix}"
    # A value of four characters or fewer would be shown whole.
    tail = f"CASE WHEN length({text}) > 4 THEN right({text}, 4) ELSE '' END"
    return f"'****' || {tail} || {suffix}"


def _view_sql(
    catalog: str, schema: str, table: str, classes: Mapping[str, DataClass]
) -> str:
    masked = [
        f"{expression} AS {_quote(column)}"
        for column, data_class in classes.items()
        if (expression := _masked_expression(column, data_class)) is not None
    ]
    replace = f" REPLACE ({', '.join(masked)})" if masked else ""
    return (
        f"CREATE VIEW {_relation(_MEMORY, schema, table)} AS "  # noqa: S608  # catalog identifiers, quoted by sqlglot
        f"SELECT *{replace} FROM {_relation(catalog, schema, table)}"
    )


def table_classes(
    schema: str, table: str, snapshot: SchemaSnapshot, *, pdf_text_allowed: bool
) -> dict[str, DataClass]:
    """The class each column of one table is masked under."""
    classes: dict[str, DataClass] = {}
    for key in sorted(snapshot.columns):
        if key[:2] != (schema, table):
            continue
        data_class = column_class(key)
        if data_class is None:
            # Identifiers, not data, so safe to log.
            logger.warning(
                f"Undeclared deployed column {'.'.join(key)}; masking it whole"
            )
            data_class = FAIL_CLOSED_CLASS
        elif data_class is DataClass.PDF_STATEMENT_TEXT and pdf_text_allowed:
            data_class = DataClass.DESCRIPTION
        classes[key[2]] = data_class
    return classes


@contextmanager
def masked_views(
    db: Database,
    classes_by_table: Mapping[tuple[str, str], Mapping[str, DataClass]],
    *,
    schemas: Collection[str],
) -> Generator[None]:
    """Make unqualified-catalog names bind to masked views inside the block.

    Builds a view for each given table only: all of them cost about 300 ms, the
    ones a query names a few. A table left out does not fall back to the real
    one; it fails to bind.
    """
    row = db.execute("SELECT current_database()").fetchone()
    catalog = str(row[0]) if row else ""
    if catalog in ("", _MEMORY):
        raise RuntimeError("Masked views need an attached database to read from.")
    try:
        for schema in sorted(schemas):
            db.execute(f"CREATE SCHEMA {_quote(_MEMORY)}.{_quote(schema)}")
        db.execute(f"CREATE SCHEMA {_MEMORY}.{_SALT_SCHEMA}")
        db.execute(
            f"CREATE TABLE {_MEMORY}.{_SALT_SCHEMA}.salt AS SELECT ? AS salt", [_SALT]
        )
        for (schema, table), classes in classes_by_table.items():
            db.execute(_view_sql(catalog, schema, table, classes))
        db.execute(f"USE {_quote(_MEMORY)}")
        yield
    finally:
        _restore(db, catalog, schemas)


def _restore(db: Database, catalog: str, schemas: Collection[str]) -> None:
    """Point the connection back at the real catalog and drop the views.

    A timed-out call can close the connection underneath the query; there is
    then nothing to restore, and the original error must reach the caller.
    """
    try:
        db.execute(f"USE {_quote(catalog)}")
        for schema in (*sorted(schemas), _SALT_SCHEMA):
            db.execute(
                f"DROP SCHEMA IF EXISTS {_quote(_MEMORY)}.{_quote(schema)} CASCADE"
            )
    except (duckdb.Error, RuntimeError) as exc:
        logger.debug(f"Masked views not cleared: {type(exc).__name__}")
