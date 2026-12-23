"""sqlglot column-lineage resolution for the dynamic SQL surface.

``redact_typed`` masks typed payloads by walking ``Annotated[T, DataClass]``
metadata. ``sql_query`` has no static return type — its shape is the caller's
query. This module recovers the same per-column ``DataClass`` mapping by
parsing the SQL, expanding ``*`` against the live schema, and resolving each
output column to a class via the ``CLASSIFICATION`` registry (and, for
``reports`` columns, each report's declared ``@report(classes=…)`` map). The
result feeds ``redact_records`` (CRITICAL masking today; whatever
``_TRANSFORMS`` does tomorrow) and sets the per-call envelope sensitivity.

Fail-closed: anything we cannot resolve is treated as the strongest-masking
class the query could touch (``_combined_class`` over all input columns), so we
over-redact rather than leak.

Scope: this module classifies columns in ``core``, ``app``, ``reports``,
``raw``, and ``prep`` — the same five schemas ``ALLOWED_QUERY_SCHEMAS``
admits, and the same five ``get_current_schema_snapshot`` reads. ``core``/
``app`` resolve via the ``CLASSIFICATION`` registry; ``reports`` via each
report's declared ``@report(classes=…)`` map (ADR-013), because SQLMesh
deploys report views as ``SELECT *`` pointers lineage cannot classify. Those
two sources are completeness-tested, so every deployed column in those three
schemas is declared and resolves.

``raw``/``prep`` answer differently and deliberately: they carry hundreds of
columns that grow with every import format, and ``raw.gsheet_<alias>`` /
``raw.pdf_<alias>`` views are minted at connect time from a user's own
headers, so no completeness test is possible. A short ``INTERNAL_CRITICAL``
declaration covers the columns that provably hold account material; every
other column resolves to ``DataClass.INTERNAL``, which passes values through.
So an undeclared column there is readable, never *unresolved*.

A query referencing a schema outside those five yields no classifiable input
columns, and an unresolvable projection over one falls back to ``AGGREGATE``
(LOW) rather than CRITICAL. Callers (the ``sql_query`` wiring) MUST restrict
the query to the allowlisted schemas before relying on this module's masking
— see the table-allowlist gate in the tool layer.

API note (sqlglot 30.8.0): after ``qualify()``, ``Column.table`` is the
alias that appeared in the SQL (e.g. ``"t"`` for ``t.amount``) or the
real table name when no alias was used. ``Column.db`` is NOT populated.
To resolve a column to (schema, table), we build a
``{alias: (schema, real_table)}`` map from the ``Table`` AST nodes, which
DO carry both ``name`` (real table) and ``db`` (schema) after qualify.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from typing import cast

import duckdb
import sqlglot
from sqlglot import MappingSchema, exp
from sqlglot.errors import OptimizeError, ParseError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope

from moneybin.database import Database
from moneybin.privacy.redaction import MaskStrength, mask_strength
from moneybin.privacy.taxonomy import (
    CLASSIFICATION,
    INTERNAL_CRITICAL,
    DataClass,
    Tier,
)
from moneybin.sql_digest import sql_digest
from moneybin.tables import SCHEMA_MIGRATIONS

logger = logging.getLogger(__name__)

# Aggregate functions that destroy individual values → LOW tier. Every other
# aggregate (SUM/AVG/MIN/MAX/STDDEV/VARIANCE) preserves the source class, which
# the generic "merge of referenced columns" path in _classify_projection
# already produces — so only the counting set needs an explicit check.
_COUNTING_AGGS: tuple[type[exp.Expr], ...] = (exp.Count,)

# (node type, argument) pairs naming an expression slot that holds a CONDITION
# rather than a returned value. A BASE COLUMN NULL-tested inside one contributes
# no class (MB-102) — see ``_only_null_tested`` for why nullity, and only
# nullity, is safe there, and ``_capped_null_test`` for why the occurrence must
# also resolve to a catalog column before the cap can be claimed.
#
#   * ``Filter.expression`` — the ``FILTER (WHERE …)`` clause, which narrows
#     which rows the aggregate sees. ``Filter.this`` (the aggregate itself) is
#     deliberately absent: `MAX(routing_number) FILTER (WHERE …)` returns the
#     column.
#   * ``If.this`` — the condition of ``CASE WHEN c THEN …`` and of DuckDB's
#     ``IF(c, a, b)``. The returned value comes from ``true`` / ``false``. In a
#     SIMPLE ``CASE x WHEN v``, this slot holds ``v`` — the compared value, not
#     a boolean — which is still never returned.
#   * ``Case.this`` — the operand slot ``x`` of that simple form, compared
#     against each ``WHEN`` value; the result is the matching branch's. Note
#     what this does and does not reach: a bare ``CASE routing_number WHEN …``
#     is NOT exempt, because `_only_null_tested` requires the column's own
#     parent to be the ``Is`` node. The slot matters only for a NULL test
#     SITTING IN it — ``CASE (routing_number IS NULL) WHEN TRUE THEN …``.
_CONDITION_SLOTS: tuple[tuple[type[exp.Expr], str], ...] = (
    (exp.Filter, "expression"),
    (exp.If, "this"),
    (exp.Case, "this"),
)


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class SqlParseError(Exception):
    """SQL did not parse under the DuckDB dialect."""


class SqlSchemaError(Exception):
    """Query references a table/column absent from the schema snapshot."""


class UnresolvedProjectionError(Exception):
    """A projection needed the conservative fallback under ``strict=True``.

    Only the build-time report-class deriver sets ``strict``; the runtime
    ``sql_query`` path always prefers a conservative answer to a refusal.
    """


# ---------------------------------------------------------------------------
# Parse cache
# ---------------------------------------------------------------------------


def _block_statements(tree: exp.Block) -> list[exp.Expr]:
    """The real statements in ``tree``, dropping parse artifacts.

    A trailing ``; -- comment`` lands as an ``exp.Semicolon`` carrying the
    comment, and a doubled ``;;`` as ``None``. Neither is a statement.
    """
    return [
        e
        for e in tree.expressions
        if e is not None and not isinstance(e, exp.Semicolon)
    ]


@functools.lru_cache(maxsize=256)
def parse_cached(sql: str) -> exp.Expr:
    """Parse ``sql`` (DuckDB dialect) with an LRU cache keyed on the exact text.

    Keyed on the raw string deliberately. Callers classify this tree but hand
    the *original* ``sql`` to DuckDB, so any rewrite on the way to the parser
    lets the classified text and the executed text disagree. Collapsing
    whitespace for a higher cache-hit rate did exactly that three ways: it
    erased the newline ending a ``--`` comment (hiding a smuggled second
    statement from the statement count), and rewrote the spacing inside quoted
    identifiers and string literals (resolving a different column than DuckDB
    reads). See #346 — cheaper cache keys are not worth reopening that gap.

    The returned expression is shared across callers via the cache — do NOT
    mutate it in place. ``expand_star`` / ``_qualified`` already ``.copy()``
    before transforming; any new caller must do the same.
    """
    try:
        tree = sqlglot.parse_one(sql, dialect="duckdb")
    except ParseError as e:
        raise SqlParseError(str(e)) from e
    # `SELECT 1; -- note` and `SELECT 1;;` parse to a Block wrapping one real
    # statement. Unwrap here so no consumer has to know Blocks exist; a Block
    # with two real statements is left intact for `is_multi_statement`.
    if isinstance(tree, exp.Block):
        statements = _block_statements(tree)
        if len(statements) == 1:
            return statements[0]
    return tree


# ---------------------------------------------------------------------------
# Schema snapshot
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SchemaSnapshot:
    """Catalog columns for every queryable schema plus a sqlglot MappingSchema.

    ``columns`` is the (schema, table, column) set for membership checks and
    the conservative fallback. ``mapping`` drives sqlglot star expansion and
    column qualification. ``version`` is the migration version this snapshot
    was built at — the cache key.
    """

    version: int
    columns: frozenset[tuple[str, str, str]]
    mapping: MappingSchema


def _schema_version(db: Database) -> int:
    try:
        row = db.execute(
            f"SELECT COALESCE(MAX(version), 0) FROM {SCHEMA_MIGRATIONS.full_name}"  # noqa: S608  # TableRef constant
        ).fetchone()
        return int(row[0]) if row else 0
    except duckdb.CatalogException:
        # app.schema_migrations absent (fresh/bootstrap/test DBs) → version 0.
        # Narrow to the catalog error so a genuine query failure still surfaces.
        return 0


@functools.lru_cache(maxsize=4)
def _build_snapshot(
    version: int, ordered_columns: tuple[tuple[str, str, str], ...]
) -> SchemaSnapshot:
    # ``ordered_columns`` preserves DuckDB's definition order (column_index) so
    # sqlglot's MappingSchema expands ``SELECT *`` in the SAME order DuckDB
    # returns columns at runtime. A frozenset here (hash-bucket order) would
    # desync the two, and the privacy classification would then be matched to
    # the wrong column — see ``redact`` in ``sql_query.py`` for why alignment
    # matters. MappingSchema wants {db: {table: {column: type}}}; types are
    # irrelevant to name-based lineage, so use a uniform placeholder.
    raw: dict[str, dict[str, dict[str, str]]] = {}
    for schema, table, column in ordered_columns:
        raw.setdefault(schema, {}).setdefault(table, {})[column] = "UNKNOWN"
    nested = cast("dict[str, object]", raw)
    return SchemaSnapshot(
        version=version,
        columns=frozenset(ordered_columns),
        mapping=MappingSchema(nested, dialect="duckdb"),
    )


# Sentinel version for snapshots not built from a live database (the build-time
# report-class deriver). Negative so it can never collide with a real
# migration version, which is always >= 0 (see _schema_version).
_SYNTHETIC_SNAPSHOT_VERSION = -1


def snapshot_from_columns(
    ordered_columns: tuple[tuple[str, str, str], ...],
) -> SchemaSnapshot:
    """Build a snapshot from an explicit column list, with no database.

    ``get_current_schema_snapshot`` is the live-catalog counterpart, used by
    the ``sql_query`` runtime path. This one backs the connectionless
    build-time report-class deriver (``report_class_derivation.py``), whose
    caller has no migration version to key the cache on — ``_build_snapshot``
    is keyed on ``(version, ordered_columns)``, so this passes the reserved
    negative sentinel instead.

    Column order drives star expansion (see ``_build_snapshot``), so callers
    that rely on ``SELECT *`` must preserve definition order; the build-time
    deriver sidesteps this entirely by rejecting ``SELECT *`` outright.
    """
    return _build_snapshot(_SYNTHETIC_SNAPSHOT_VERSION, ordered_columns)


def get_current_schema_snapshot(db: Database) -> SchemaSnapshot:
    """Return a SchemaSnapshot whose expensive MappingSchema build is cached.

    Per call this issues two cheap catalog queries (the migration version and
    the column list); both are sub-millisecond on a local DuckDB and dwarfed by
    the per-call connection open. The costly part — building the sqlglot
    ``MappingSchema`` — is memoised by ``_build_snapshot`` keyed on (version,
    ordered columns), so it runs only when the schema actually changes.

    The schema list must stay identical to ``sql_query.ALLOWED_QUERY_SCHEMAS``.
    A schema admitted by the gate but missing here does not fail closed: every
    one of its columns misses ``snapshot.columns``, ``_column_key`` returns None,
    the projection declines, ``_table_scope_max`` sees no classified table in
    scope, and ``_conservative_floor`` answers AGGREGATE — LOW and passthrough,
    for a column that may be declared CRITICAL. Widening one list without the
    other is a leak, not a refusal.

    Columns are ordered by ``column_index`` (DuckDB's definition order) so star
    expansion matches the runtime column order — see ``_build_snapshot``.
    """
    version = _schema_version(db)
    rows = db.execute(
        """
        SELECT schema_name, table_name, column_name
        FROM duckdb_columns()
        WHERE schema_name IN ('core', 'app', 'reports', 'raw', 'prep')
        ORDER BY schema_name, table_name, column_index
        """
    ).fetchall()
    ordered_columns = tuple((str(s), str(t), str(c)) for s, t, c in rows)
    return _build_snapshot(version, ordered_columns)


# ---------------------------------------------------------------------------
# Table-alias map: alias → (schema, real_table)
# ---------------------------------------------------------------------------


def _build_alias_map(tree: exp.Expr) -> dict[str, tuple[str, str]]:
    """Map every table alias (or name-as-alias) to (schema, real_table).

    After ``qualify()``, Table nodes carry the real ``name`` and ``db``
    (schema); the ``alias`` field is what the query used (e.g. ``"t"``).
    When no alias was written, sqlglot sets alias = name (the table name).
    """
    alias_map: dict[str, tuple[str, str]] = {}
    for tbl in tree.find_all(exp.Table):
        schema = tbl.db  # populated by qualify for schema-qualified tables
        real_name = tbl.name
        alias = tbl.alias or real_name
        if schema and real_name:
            alias_map[alias] = (schema, real_name)
            # Also register the real name directly (covers the no-alias case
            # where qualify sets alias = name, plus direct name references).
            alias_map[real_name] = (schema, real_name)
    return alias_map


def _ambiguous_aliases(tree: exp.Expr) -> frozenset[str]:
    """Alias names a **tree-wide** ``_build_alias_map`` cannot answer for.

    ``_build_alias_map`` is last-write-wins, so one alias bound to two different
    tables anywhere in the tree — legal SQL, and what a ``UNION`` branch or a
    subquery reusing ``a`` produces — resolves to whichever table sqlglot walked
    last. ``resolve_output_classes`` sidesteps this by building its map per
    branch; callers that genuinely need one map for the whole tree consult this
    set instead and fail closed on the names it holds, rather than resolving a
    column against a table it never came from.

    Pass the tree ``_build_alias_map`` gets. Both read ``Table.db``, so both see
    only tables that carry a schema — written qualified, or qualified by
    :func:`_qualified`. A tree where *no* table does leaves both empty, which is
    safe because nothing resolves for a collision to matter to; a tree where only
    some do would hide a collision here that ``_build_alias_map`` still answers
    for. Note this is the opposite precondition to
    :func:`read_column_classes`, which requires the unqualified tree.
    """
    bound: dict[str, set[tuple[str, str]]] = {}
    for tbl in tree.find_all(exp.Table):
        schema, real_name = tbl.db, tbl.name
        if not (schema and real_name):
            continue
        for key in {tbl.alias or real_name, real_name}:
            bound.setdefault(key, set()).add((schema, real_name))
    return frozenset(name for name, tables in bound.items() if len(tables) > 1)


# ---------------------------------------------------------------------------
# Star expansion + input-column collection
# ---------------------------------------------------------------------------


def _qualified(tree: exp.Expr, snapshot: SchemaSnapshot) -> exp.Expr:
    """Return a copy with stars expanded and columns qualified to real tables.

    ``qualify`` resolves table aliases, expands ``SELECT *`` against the
    schema, and stamps every Column with its source table alias. We do this
    once; both expand_star and resolution consume the qualified tree.
    """
    try:
        return qualify(
            tree.copy(),
            schema=snapshot.mapping,
            dialect="duckdb",
            validate_qualify_columns=False,  # don't raise on unresolved; we fall back
        )
    except OptimizeError as e:
        raise SqlSchemaError(str(e)) from e


def expand_star(tree: exp.Expr, snapshot: SchemaSnapshot) -> exp.Expr:
    """Expand ``*`` / ``t.*`` against the schema; returns a new qualified tree.

    Public alias for ``_qualified`` — gives callers a stable name for the
    star-expansion step (which sqlglot folds into ``qualify``) without exposing
    the internal helper.
    """
    return _qualified(tree, snapshot)


def _scope_source_names(tree: exp.Expr) -> frozenset[str]:
    """Every qualifier in ``tree`` that must NOT resolve against the catalog.

    An allow-list, inverted into the set ``_column_key`` refuses: a name stays
    resolvable only when every binder of it in the query is a real catalog
    table. Anything else that binds a name SHADOWS a same-named base table —
    plain SQL semantics, not a security rule: given ``WITH dim_accounts AS (…)
    SELECT … FROM dim_accounts``, the reference is the CTE and the catalog
    table is invisible. The binders that are not a catalog table are every
    ``exp.DerivedTable`` (CTE, subquery, ``VALUES``, ``UNNEST``, ``LATERAL``),
    a ``PIVOT`` / ``UNPIVOT`` (whose output DuckDB generates, so a column may
    answer to a catalog name while holding any arm the author wrote), a table
    function, and a table reference to a CTE (``FROM c AS dim_accounts``). A
    qualifier no catalog table binds at all is refused too — DuckDB rejects a
    table's real name once it is aliased, so only a stray guess reaches it.

    Enumerating binders case by case was the earlier shape, and each kind it
    missed returned a CRITICAL value at tier LOW; inverting it means a new
    binding syntax over-redacts instead. The projection path also refuses
    these through ``_source_scope_of``; the scope-free paths
    (``resolve_placeholder_classes``, ``resolve_projection_sources``) have
    only this set.

    Deliberately whole-query rather than per-scope: a name bound anywhere is at
    worst declined here and answered by ``_conservative_floor``, so a too-wide
    set over-redacts, while a too-narrow one under-redacts.
    """
    # Case-folded: DuckDB matches identifiers case-insensitively, and the
    # unqualified fallback tree keeps the author's spelling (`WITH C … FROM c`).
    ctes = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    catalog: set[str] = set()
    other = {node.alias_or_name for node in tree.find_all(exp.DerivedTable)}
    other |= {pivot.alias for pivot in tree.find_all(exp.Pivot)}
    for tbl in tree.find_all(exp.Table):
        name = tbl.alias or tbl.name
        if _is_catalog_binder(tbl) and (tbl.db or tbl.name.lower() not in ctes):
            catalog.add(name)
        else:
            other.add(name)
    used = {col.table for col in tree.find_all(exp.Column)}
    return frozenset(n for n in other | (used - catalog) if n)


def _renames_columns(node: exp.Expr) -> bool:
    """True if ``node``'s alias carries a column list (``AS d(a, b, …)``).

    The list renames the source's columns BY POSITION, so a name read through it
    need not be the column of that name: ``core.dim_accounts AS d(account_id,
    account_type, routing_number)`` makes ``d.account_type`` the routing number.
    """
    alias = node.args.get("alias")
    return isinstance(alias, exp.TableAlias) and bool(alias.columns)


def _is_catalog_binder(tbl: exp.Table) -> bool:
    """True if ``tbl`` binds its name to a catalog table's own, unrenamed columns.

    A pivot generates the columns its name exposes, a table function's output
    is not a table, and a column-list alias renames by position; none may lend
    a catalog column's class. The caller decides whether a schema-less name is
    a CTE reference, since only it knows how this tree resolves names.
    """
    return (
        not tbl.args.get("pivots")
        and isinstance(tbl.this, exp.Identifier)
        and not _renames_columns(tbl)
    )


def _catalog_key(
    col: exp.Column,
    scope: Scope | None,
    alias_map: dict[str, tuple[str, str]],
    snapshot: SchemaSnapshot,
    shadowed: frozenset[str],
) -> tuple[str, str, str] | None:
    """The catalog column ``col`` reads where its FROM binds it, or None.

    Per-scope where a scope binds ``col.table``, so ``dim_accounts`` bound to
    ``core.dim_accounts`` inside one CTE still resolves while the same name
    bound to a CTE in the outer query does not — a whole-query set cannot tell
    the two apart. The key comes from that binder itself, never the alias map,
    which is last-write-wins across scopes: ``FROM app.account_links t WHERE
    EXISTS (SELECT 1 FROM app.merchant_links t)`` mapped ``t`` to the inner
    table and returned an ACCOUNT_IDENTIFIER as RECORD_ID/LOW. Where no scope on
    the chain binds the name, ``shadowed`` (``_scope_source_names``) and the
    alias map answer for the whole query.
    """
    binding = _binding_scope(col, scope) if scope is not None else None
    if binding is None:
        return _column_key(col, alias_map, snapshot, shadowed)
    source = binding.selected_sources[col.table][1]
    if not (isinstance(source, exp.Table) and _is_catalog_binder(source)):
        return None
    if not source.db:
        return _bare_catalog_key(source.name, col.name, snapshot)
    key = (source.db, source.name, col.name)
    return key if key in snapshot.columns else None


def _bare_catalog_key(
    table: str, column: str, snapshot: SchemaSnapshot
) -> tuple[str, str, str] | None:
    """The catalog key for a schema-less ``table.column``; the snapshot names the schema."""
    for actual_schema, t, c in snapshot.columns:
        if t == table and c == column:
            return (actual_schema, t, c)
    return None


def _column_key(
    col: exp.Column,
    alias_map: dict[str, tuple[str, str]],
    snapshot: SchemaSnapshot,
    shadowed: frozenset[str] = frozenset(),
) -> tuple[str, str, str] | None:
    """Map a qualified Column to (schema, table, column), or None if unresolved.

    After qualify(), col.table is the alias or dealiased table name.
    col.db is NOT populated. We resolve via the alias_map.

    ``shadowed`` is every qualifier that must not resolve against the catalog
    (see ``_scope_source_names``). Both lookups below would otherwise produce a
    false-positive catalog hit for a name a CTE, pivot, or other non-table
    binds: ``_build_alias_map`` walks ``Table`` nodes *inside* CTE bodies, so
    ``core.dim_accounts`` self-registers under the bare key ``dim_accounts``,
    and the bare-name scan matches any qualifier spelled like a catalog table.
    Scope-free resolution callers must pass it; the projection path reaches
    this only through ``_catalog_key``, and ``collect_input_columns``
    deliberately does not pass it (see its docstring).
    """
    name = col.name
    table_ref = col.table  # alias or real table name
    if not table_ref:
        return None
    if table_ref in shadowed:
        return None

    # Resolve alias → (schema, real_table)
    if table_ref in alias_map:
        schema, real_table = alias_map[table_ref]
        key = (schema, real_table, name)
        return key if key in snapshot.columns else None

    # No alias hit — unqualified table reference; the snapshot names the schema.
    return _bare_catalog_key(table_ref, name, snapshot)


def collect_input_columns(
    tree: exp.Expr, snapshot: SchemaSnapshot
) -> set[tuple[str, str, str]]:
    """All (schema, table, column) tuples referenced anywhere in the query.

    Intentionally does NOT pass ``shadowed`` to ``_column_key``. Its only
    consumer is ``_scope_input_max``, which computes a conservative *floor* —
    there, resolving a CTE-qualified column to a same-named catalog table can
    only ADD a class to the max, never remove one, so the shadowing imprecision
    is safe and the extra reach is desirable. On the resolution path the same
    imprecision is a leak, which is why ``_resolve_projection`` resolves through
    ``_catalog_key`` instead.
    """
    alias_map = _build_alias_map(tree)
    found: set[tuple[str, str, str]] = set()
    for col in tree.find_all(exp.Column):
        key = _column_key(col, alias_map, snapshot)
        if key is not None:
            found.add(key)
    return found


# ---------------------------------------------------------------------------
# Output-class resolution + aggregation tier rules
# ---------------------------------------------------------------------------


# The schemas where an undeclared column is readable, not a declaration gap.
_INTERNAL_SCHEMAS = frozenset({"raw", "prep"})


def _class_of_key(key: tuple[str, str, str]) -> DataClass | None:
    schema, table, column = key
    dc = CLASSIFICATION.get((schema, table), {}).get(column)
    if dc is not None:
        return dc
    # reports.* columns are declared on the @report runner, not in
    # CLASSIFICATION — SQLMesh deploys the view as a `SELECT *` pointer that
    # lineage can't classify (ADR-013).
    if schema == "reports":
        return reports_class_map().get((schema, table), {}).get(column)
    # raw/prep: a short CRITICAL declaration, everything else INTERNAL. Resolved
    # HERE rather than at the redaction layer so `class_fingerprint` — which
    # keys on the classes of every column a query reads — moves when a
    # declaration is added, forcing saved reports to re-derive.
    if schema in _INTERNAL_SCHEMAS:
        declared = INTERNAL_CRITICAL.get((schema, table), {}).get(column)
        return declared if declared is not None else DataClass.INTERNAL
    return None


# THE fail-closed class for this module, and for sql_query's runtime
# name-mismatch fallback. One class, one meaning: "a value reached the user
# without lineage establishing what it holds." Two paths reach it — a deployed
# catalog column with no declaration (a registry gap, not a query problem), and
# a runtime column no projection resolved to — and both want the same outcome,
# so they share the constant rather than growing a second fail-closed pattern
# beside it. UNRESOLVED masks WHOLE; see its taxonomy comment for why the
# partial ACCOUNT_IDENTIFIER mask is the wrong tool here.
FAIL_CLOSED_CLASS = DataClass.UNRESOLVED


def _coverage_gap_class(key: tuple[str, str, str], sql_for_log: str) -> DataClass:
    schema, table, column = key
    sql_hash = sql_digest(sql_for_log) if sql_for_log else "n/a"
    # schema/table/column are identifiers, not data — safe to log (No PII in logs).
    logger.warning(
        f"sql_lineage: undeclared deployed column {schema}.{table}.{column}; "
        f"failing closed (sql sha256={sql_hash})"
    )
    return FAIL_CLOSED_CLASS


def _combined_class(classes: list[DataClass]) -> DataClass:
    """The single class describing a value drawn from ALL of ``classes``.

    Max by (mask strength, tier) — see the comment on the ``max`` below for why
    strength leads — with one exception: **two DIFFERENT CRITICAL classes have
    no representative.** Their transforms are not interchangeable — ROUTING_NUMBER
    masks WHOLE while INSTITUTION_ACCOUNT_NUMBER masks PARTIALLY (``"****" +
    value[-4:]``) — so standing one in for the other publishes the last four
    characters of a value it does not describe. A bare ``max`` picks the first
    maximal element, making mask STRENGTH depend on source order: ``last_four ||
    routing_number`` returned ``****0021`` (the real routing number's last four)
    while ``routing_number || last_four`` correctly returned ``*****``. The same
    order-dependence appeared across a UNION, where one output position draws
    values from every branch. Disagreement at CRITICAL therefore collapses to
    the whole-masking ``FAIL_CLOSED_CLASS``.

    A UNANIMOUS CRITICAL class is kept: it genuinely describes every value in
    the position, so collapsing it would discard a correct, more specific answer
    (and turn ``SELECT last_four`` into a whole mask).

    Below CRITICAL the identified max is the more informative answer;
    collapsing there would inflate a HIGH bound to CRITICAL, the
    over-classification this module must not introduce.

    ``classes`` must be non-empty; every caller already guards that.
    """
    # Rank on (mask strength, tier) — strength first, tier only as the
    # tie-break. Tier says how sensitive a class is; it says NOTHING about how
    # hard its transform hides a value, and seven classes above Tier.LOW are
    # `_passthrough` today (BALANCE, DESCRIPTION, INCOME_AMOUNT, MERCHANT_NAME,
    # TXN_AMOUNT, TXN_DATE, USER_NOTE — PR 3 wires their transforms). Strength
    # first keeps whichever input masks hardest, so the merged class can never
    # mask more weakly than any value the position actually draws from.
    #
    # `best` is therefore not guaranteed to be the highest-TIER input, so the
    # CRITICAL branch below could stop firing if a future non-CRITICAL class
    # masked WHOLE. That direction over-masks rather than leaking, and
    # `test_two_disagreeing_critical_classes_still_collapse` derives its pairs
    # from the registry so the change is red rather than silent.
    best = max(classes, key=lambda c: (mask_strength(c), c.tier))
    if best.tier is not Tier.CRITICAL:
        return best
    at_top = {c for c in classes if c.tier is Tier.CRITICAL}
    return best if len(at_top) == 1 else FAIL_CLOSED_CLASS


def _scope_input_max(
    select: exp.Expr, snapshot: SchemaSnapshot, sql_for_log: str
) -> DataClass:
    """``_combined_class`` over ``select``'s inputs; AGGREGATE when it has none.

    Alias resolution is local to ``select``: ``collect_input_columns`` builds the
    alias map from this subtree alone. That locality is the point — a UNION can
    reuse one alias for different tables across branches, so a single tree-wide
    alias map (last-write-wins) would resolve a branch's column against the
    wrong branch's table and silently drop the CRITICAL column we are falling
    back to protect. ``_conservative_floor`` restores whole-query coverage by
    calling this once per scope instead of widening the map.

    An undeclared deployed column among the inputs raises the floor to CRITICAL
    (via ``_coverage_gap_class``) rather than being silently skipped: the
    registry is incomplete, so nothing in this scope can be trusted LOW.

    Widening note: ``collect_input_columns`` gathers every column referenced
    anywhere in ``select`` — including a JOIN condition or WHERE clause — not
    just the projection being classified, so a query joining an undeclared view
    raises this floor even when only a declared column is projected. This is
    intentional (coherent with the merge-over-all-inputs design), not a bug.
    """
    best: DataClass = DataClass.AGGREGATE
    for key in collect_input_columns(select, snapshot):
        dc = _class_of_key(key) or _coverage_gap_class(key, sql_for_log)
        best = _combined_class([best, dc])
    return best


def _tables_in_scope(tree: exp.Expr, snapshot: SchemaSnapshot) -> set[tuple[str, str]]:
    """Every classified ``(schema, table)`` ``tree`` reads from, however it reads it.

    Resolution mirrors ``tables_outside_schemas``: schema-qualified tables are
    taken directly, bare names are resolved against the snapshot (and a name
    matching in two schemas contributes both — over-inclusion only raises a
    floor, never lowers one).

    CTE names are deliberately NOT filtered out here. A CTE named after a
    catalog table contributes that table's columns to the floor, which
    over-redacts a query that never touched the real table. That is the safe
    direction, and it is the same trade ``collect_input_columns`` already makes
    by not passing ``shadowed`` — see its docstring.

    Identifiers are matched case-insensitively and returned in the *snapshot's*
    casing, for the reason ``tables_outside_schemas`` case-folds: DuckDB resolves
    identifiers without regard to case, and callers pass the tree exactly as the
    user wrote it. Comparing raw casing against the snapshot returned an empty
    set for ``FROM CORE.DIM_ACCOUNTS`` — a table every gate had already admitted
    — which floors a table-scoped bound at AGGREGATE and empties the
    dynamic-report drift key. Returning the snapshot's own casing is what lets
    the result be looked up in ``snapshot.columns`` by the callers here.
    """
    canonical: dict[tuple[str, str], tuple[str, str]] = {}
    by_name: dict[str, set[tuple[str, str]]] = {}
    for schema, table, _col in snapshot.columns:
        canonical[(schema.lower(), table.lower())] = (schema, table)
        by_name.setdefault(table.lower(), set()).add((schema, table))
    found: set[tuple[str, str]] = set()
    for tbl in tree.find_all(exp.Table):
        name = tbl.name.lower()
        if tbl.db:
            # An unknown qualified table keeps its written form: it contributes
            # no columns either way, and inventing a canonical name for a table
            # the snapshot has never seen would claim knowledge we lack.
            found.add(canonical.get((tbl.db.lower(), name), (tbl.db, tbl.name)))
        else:
            found |= by_name.get(name, set())
    return found


def is_pdf_seed_table(schema: str, table: str) -> bool:
    """True for ``raw.pdf_seeds`` and every ``raw.pdf_<alias>`` view over it."""
    return schema.lower() == "raw" and table.lower().startswith("pdf_")


def reads_pdf_seeds(tree: exp.Expr, snapshot: SchemaSnapshot) -> bool:
    """True when ``tree`` names a table holding rows stored from a PDF."""
    return any(is_pdf_seed_table(*key) for key in _tables_in_scope(tree, snapshot))


def _table_scope_max(
    tree: exp.Expr, snapshot: SchemaSnapshot, sql_for_log: str
) -> DataClass:
    """``_combined_class`` over EVERY column of every classified table ``tree`` reads.

    The column-reference floor (``_scope_input_max``) can only see columns the
    query NAMES. A projection that names none — ``SELECT dim_accounts FROM
    core.dim_accounts`` (DuckDB's whole-row pseudo-column), ``SELECT
    UNNEST(dim_accounts) …``, or a ``*`` over a ``SUMMARIZE`` — still returns
    every column of the table, so a floor built from named columns alone floors
    at AGGREGATE (LOW) and hands back ``routing_number`` in the clear.

    Reading a table is therefore treated as putting ALL of its columns in reach,
    which is exactly what those constructs do. This over-redacts an unresolvable
    projection over a table whose sensitive columns it never touched; that cost
    is accepted, because the alternative is trusting a decomposition we already
    know we could not perform.
    """
    columns_by_table: dict[tuple[str, str], set[str]] = {}
    for schema, table, col in snapshot.columns:
        columns_by_table.setdefault((schema, table), set()).add(col)
    best: DataClass = DataClass.AGGREGATE
    # Sorted, not set-ordered: a first-past-the-post max over a set reports a
    # different class run to run whenever a table carries two classes at its top
    # tier. `classes_returned` is user- and audit-visible and must be
    # reproducible.
    for schema, table in sorted(_tables_in_scope(tree, snapshot)):
        for col in sorted(columns_by_table.get((schema, table), set())):
            key = (schema, table, col)
            # One warning per undeclared table, not per undeclared column: the
            # gap is a property of the registry entry, and the first hit already
            # pins the floor at its ceiling.
            dc = _class_of_key(key)
            if dc is None:
                return _coverage_gap_class(key, sql_for_log)
            best = _combined_class([best, dc])
    # A table-level bound names a TIER, never a column. At CRITICAL that
    # distinction is load-bearing, so the bound is reported as UNRESOLVED rather
    # than as whichever CRITICAL column sorted first:
    #
    #   * The CRITICAL transforms are not interchangeable. ACCOUNT_IDENTIFIER
    #     masks PARTIALLY (``"****" + value[-4:]``), which for a value we could
    #     not identify would publish its last four characters — and on the
    #     whole-row STRUCT that ``SELECT dim_accounts FROM core.dim_accounts``
    #     returns, it raises rather than masking at all.
    #   * Reporting `institution_account_number` for a whole-row struct claims a
    #     precision this path does not have.
    #
    # Below CRITICAL the merged class is kept. Reporting UNRESOLVED there would
    # inflate a HIGH bound to CRITICAL, which is the over-classification this
    # floor must not introduce.
    return FAIL_CLOSED_CLASS if best.tier is Tier.CRITICAL else best


def _conservative_floor(
    tree: exp.Expr, snapshot: SchemaSnapshot, sql_for_log: str
) -> DataClass:
    """The class an unresolved projection takes: merged over EVERY scope.

    **THE INVARIANT, stated once:** a projection is classified LOW only when we
    positively established what it is. Anything unresolved, opaque, or
    unexpanded takes a floor computed from the classified TABLES in scope — not
    from whichever columns happened to resolve, and never from a local scope
    that contains no catalog column at all.

    Two independent floors are combined, because each covers a blind spot of the
    other:

    * **Per-scope column merge** (``_scope_input_max`` over every SELECT in the
      tree). Precise where the query names its
      columns. Walking every SELECT —
      each with its own local alias map, so per-branch alias correctness
      survives — is what keeps a CTE body (``SELECT v FROM c15``) or a
      CTE-only UNION branch from flooring at AGGREGATE and propagating that LOW
      outward as a real answer. That was the depth-exhaustion leak: a deep CTE
      chain over ``routing_number`` returned it unmasked.
    * **Table-scope max** (``_table_scope_max``). Covers the projections that
      name NO column at all — the whole-row pseudo-column and the
      ``PIVOT``/``UNPIVOT``/``SUMMARIZE``/``COLUMNS(…)`` family — where the
      column floor legitimately finds nothing and therefore says AGGREGATE.
      That was the second leak, through the same door.

    "None resolvable" → AGGREGATE (LOW) now means something much narrower than
    it used to: the query reads no classified table at all (e.g. a projection
    over a ``VALUES`` list, whose values are the caller's own literals rather
    than database data). It remains correct only because the caller restricts
    the query to the classified schemas — core/app via CLASSIFICATION, reports
    via declared @report class maps, raw/prep via INTERNAL_CRITICAL.
    See the module docstring.
    """
    # Never log the raw SQL — it can carry literal PII (e.g. a description or
    # account-number filter). A short hash gives forensic correlation without
    # leaking content (No PII in logs).
    sql_hash = sql_digest(sql_for_log) if sql_for_log else "n/a"
    logger.warning(
        f"sql_lineage: unresolved projection; conservative fallback (sql sha256={sql_hash})"
    )
    best: DataClass = DataClass.AGGREGATE
    for select in tree.find_all(exp.Select):
        dc = _scope_input_max(select, snapshot, sql_for_log)
        best = _combined_class([best, dc])
    table_dc = _table_scope_max(tree, snapshot, sql_for_log)
    floor = _combined_class([best, table_dc])
    # A floor is a BOUND over what the query could touch — never a statement
    # about the projection, which is by definition unresolved on this path. At
    # CRITICAL that distinction leaks, so ANY critical floor collapses to the
    # whole-masking FAIL_CLOSED_CLASS (the same rule, for the same reason, that
    # `_table_scope_max` applies to its own bound):
    #
    #   * `best` is the max over every column the query NAMES ANYWHERE —
    #     `_scope_input_max` deliberately scans WHERE and JOIN predicates too —
    #     so it can name a class describing a completely different value than
    #     the one projected. Adding an unrelated `WHERE last_four IS NOT NULL`
    #     to a whole-row `(dim_accounts).routing_number` projection used to flip
    #     it from `*****` to `****0021`: an equal-CRITICAL tie returned
    #     INSTITUTION_ACCOUNT_NUMBER, whose PARTIAL mask published four digits
    #     of the real routing number.
    #   * Naming any specific CRITICAL class here claims a precision this path
    #     does not have, and CRITICAL transforms are not interchangeable.
    #
    # Below CRITICAL the stronger of the two floors is kept. Reporting
    # UNRESOLVED there would
    # inflate a HIGH bound to CRITICAL.
    return FAIL_CLOSED_CLASS if floor.tier is Tier.CRITICAL else floor


def _within_subquery(node: exp.Expr, stop: exp.Expr) -> bool:
    """True if ``node`` sits inside a scalar subquery nested within ``stop``.

    ``node is stop`` is False by definition — nothing lies strictly between a
    node and itself. The guard is load-bearing, not defensive: the walk starts
    at ``node.parent``, so without it a projection that IS the aggregate
    (``COUNT(*)`` as the whole projection) walks straight PAST ``stop`` and
    keeps climbing. Inside a derived table it then reaches the enclosing
    ``exp.Subquery`` and answers True, suppressing the counting-aggregate rule
    for ``SELECT n FROM (SELECT COUNT(*) AS n FROM …) sub``. That misfire used
    to be invisible because the projection fell through to the permissive
    "no exp.Column → AGGREGATE" branch and landed on the right answer for the
    wrong reason; once that branch learned to decline on an unexpanded ``Star``
    (``COUNT(*)`` holds one), the misfire became a visible over-classification.
    """
    if node is stop:
        return False
    parent = node.parent
    while parent is not None and parent is not stop:
        if isinstance(parent, exp.Subquery):
            return True
        parent = parent.parent
    return False


def _is_null_test_operand(node: exp.Expr) -> bool:
    """True if ``node`` is the operand of an ``IS NULL`` / ``IS NOT NULL`` test.

    Read from ``node``'s OWN parent, never from the enclosing condition:
    ``COALESCE(routing_number, '') IS NULL`` is a null test on an expression
    over the column, and its sibling argument can carry the value.
    ``IS NOT NULL`` differs only by an ``exp.Not`` above the ``exp.Is``, which
    the caller's upward walk passes through.
    """
    parent = node.parent
    return isinstance(parent, exp.Is) and any(
        isinstance(parent.args.get(side), exp.Null)
        and parent.args.get(side) is not node
        for side in ("this", "expression")
    )


def _only_null_tested(node: exp.Expr, stop: exp.Expr) -> bool:
    """True if ``node`` reaches ``stop`` only as the operand of a NULL test.

    **Why nullity and not "any condition".** The tempting rule — a column in a
    condition slot contributes no class, because only the predicate's truth
    value escapes — is FALSE, and a review caught it returning a real routing
    number at LOW. A ``CASE`` branch chooses a literal, and nothing stops that
    literal from being the digit the condition just tested:

        CASE WHEN substr(routing_number,1,1)='0' THEN '0'
             WHEN substr(routing_number,1,1)='1' THEN '1' … END

    Ten branches recover one character and nine concatenated projections
    recover the whole number, from one query. ``MAX('0') FILTER (WHERE
    substr(routing_number,1,1)='0')`` does it with no ``CASE`` at all, and
    ``CASE substr(routing_number,1,1) WHEN '0' THEN '0' …`` through the operand
    slot. "Only compared" does not imply "cannot reach the output".

    Nullity is exempt because it is capped, not because it is a condition:
    ``IS NULL`` has ONE answer per row per base column WHOSE NULLNESS IS ITS
    OWN, so N projections of it return N copies of one bit, while ``substr(col,
    i, 1) = 'd'`` interrogates a different piece of the value each time. That
    cap is what the general rule lacked.

    Every qualifier in that sentence is load-bearing, and this function
    establishes NONE of them — it answers position only. An alias names any
    expression, so ``d IS NULL`` over ``NULLIF(substr(col,1,1),'0')`` is an
    equality probe in nullity's spelling. The caller pairs this with
    :func:`_capped_null_test`, which establishes that the occurrence is a
    catalog column; neither is sufficient alone.

    THE CAP IS NOT ABSOLUTE, and the exception is written down rather than
    hidden. An outer join null-extends its optional side, so on that side
    ``IS NULL`` reports the ``ON`` predicate — which the author writes — instead
    of the column::

        SELECT COUNT(*) FILTER (WHERE j.routing_number IS NULL) …
        FROM core.dim_accounts a
        LEFT JOIN core.dim_accounts j
               ON j.account_id = a.account_id
              AND substr(a.routing_number, 1, 1) = '0'

    Ninety such arms recover the value. This is NOT a hole this rule opened: the
    shipped counting-aggregate collapse has it identically — ``COUNT(j.account_id)``
    over the same joins returns the same ninety bits at LOW, with no ``IS NULL``
    anywhere — so closing it here alone would leave two behaviours for one
    question. Both are deliberate reconstruction, documented as out of scope in
    privacy-data-classification.md → "What the masking protects against".

    It also discloses nothing new. ``COUNT(col)`` has collapsed to AGGREGATE
    since long before this rule, so ``COUNT(*) - COUNT(last_four)`` already
    returns the NULL count unmasked — the exact number MB-102 asked for. This
    accepts two further spellings of a published number rather than opening a
    channel.

    Terminates AT ``stop`` (the projection root) rather than at the tree root,
    so a condition in an enclosing query can never exempt a column this
    projection returns — the trap ``_within_subquery`` documents from the other
    direction. A bare ``SELECT last_four IS NULL`` therefore stays classified:
    its ``Is`` IS the projection, so no condition slot lies between.
    """
    if not _is_null_test_operand(node):
        return False
    child = node.parent
    while child is not None and child is not stop:
        parent = child.parent
        if parent is None:
            return False
        if any(
            isinstance(parent, kind) and parent.args.get(slot) is child
            for kind, slot in _CONDITION_SLOTS
        ):
            return True
        child = parent
    return False


def _filter_predicate_is_pure_columns(filt: exp.Filter) -> bool:
    """True if ``filt``'s ``FILTER (WHERE …)`` predicate contains no literal and no bound placeholder.

    That is the full check — this does NOT positively verify the predicate is
    built only from columns and operators over them; `last_four =
    CURRENT_DATE` or `last_four = some_free_function()` also pass, since
    neither is an `exp.Literal` or a placeholder. That is fine for this gate's
    purpose: what it must rule out is a value the CALLER supplies and can vary
    call to call, and neither of those examples is one.

    The instant a literal or a bound placeholder appears, the caller DOES
    control one side of the comparison and can vary it call to call —
    `COUNT(*) FILTER (WHERE last_four = $acct)` and `... = '1234'` are both
    an existence oracle a caller can walk across the whole value space, the
    exact reconstruction #562 fenced FILTER predicates against (see
    ``_only_null_tested``'s docstring). This gate is what lets
    ``_counting_filter_predicate_is_exemptable`` stop suppressing a pure
    column-to-column predicate (#440) without reopening that fence for a
    literal or bound one.
    """
    predicate = filt.args.get("expression")
    if predicate is None:
        return False
    return next(predicate.find_all(exp.Literal, *PLACEHOLDER_NODES), None) is None


def _within_counting_agg(node: exp.Expr, stop: exp.Expr) -> bool:
    """True if ``node`` sits inside a counting aggregate at or below ``stop``.

    A column inside ``COUNT(...)`` / ``COUNT(DISTINCT ...)`` is collapsed to a
    count — its value never surfaces. Unlike ``_within_subquery`` this checks
    ``stop`` itself, so a projection that *is* the count (``COUNT(account_id)``)
    is handled correctly.
    """
    parent = node.parent
    while parent is not None:
        if isinstance(parent, _COUNTING_AGGS):
            return True
        if parent is stop:
            break
        parent = parent.parent
    return False


def _enclosing_counting_filter(node: exp.Expr, stop: exp.Expr) -> exp.Filter | None:
    """The ``Filter`` node whose predicate ``node`` sits in, if its ``this`` is a counting agg.

    ``FILTER (WHERE …)``'s predicate is a syntactic SIBLING of the aggregate it
    modifies — sqlglot parses ``COUNT(*) FILTER (WHERE c = x)`` as
    ``Filter(this=Count(...), expression=Where(...))`` — so a column in the
    predicate is never a descendant of the ``Count`` and ``_within_counting_agg``'s
    ancestor walk never finds it. That made
    `COUNT(*) FILTER (WHERE ref_value = account_id)` mask the row count itself
    instead of returning it (#440), the same way a bare NULL test used to
    (MB-102) before ``_only_null_tested`` gave it a position-only exemption.

    POSITION only: returns the enclosing ``Filter`` (or ``None``) without
    judging whether that Filter's predicate is actually safe to drop. Scope
    stays ``_COUNTING_AGGS`` (``Count``-only) deliberately — a FILTER
    predicate never reaches the output for ANY aggregate, so `SUM(x) FILTER
    (WHERE critical)` is arguably the same shape, but widening this to every
    `Filter` would ALSO stop masking that case, which `_COUNTING_AGGS` was
    deliberately scoped to keep masking (see its module comment). That
    broader change is a decision to make explicitly, not a side effect of
    fixing #440 — do not widen this without taking it.

    The caller pairs this with ``_counting_filter_predicate_is_exemptable``,
    which judges the WHOLE predicate this Filter names — not this occurrence
    alone. Judging per occurrence let one side's identity rescue an unrelated
    side that had none: `last_four = t.g`, where `t.g` reads a derived
    table's `'1234' AS g`, dropped `last_four` alone (it resolves; `t.g`
    doesn't) and left `t.g` to resolve to `AGGREGATE` through its own
    projection — a caller's literal, hoisted one hop into a derived table,
    reaching the output as an unmasked count. The whole-predicate answer is
    what closes that: ``t.g`` failing means NEITHER side drops.
    """
    child = node
    parent = node.parent
    while parent is not None:
        if (
            isinstance(parent, exp.Filter)
            and parent.args.get("expression") is child
            and isinstance(parent.args.get("this"), _COUNTING_AGGS)
        ):
            return parent
        if parent is stop:
            return None
        child = parent
        parent = parent.parent
    return None


# Depth bound for CTE / derived-table recursion. The deepest reports model
# (recurring_subscriptions) chains three levels; 16 leaves ample headroom while
# guaranteeing termination on a pathological nesting.
#
# Exhausting it makes the column UNRESOLVED, which is only safe because the
# unresolved answer is produced at the outermost projection by
# ``_conservative_floor`` — never by the local CTE body, which typically holds
# no catalog column and would floor at AGGREGATE (LOW). A previous revision of
# this comment claimed exhaustion "is not a leak" while the code floored
# locally; it was a leak (a 17-deep chain over ``routing_number`` returned it in
# the clear). Do not reintroduce a local floor for the nested path.
_MAX_SCOPE_DEPTH = 16


@dataclass(frozen=True)
class _ResolveCtx:
    """Per-call resolution state threaded through nested-scope recursion.

    ``seen`` holds ``id()`` of the scopes already entered on this path, which is
    what makes a self-referencing (``WITH RECURSIVE``) CTE terminate instead of
    looping. Every scope is kept alive by the root scope for the duration of the
    call, so the ids cannot be recycled underneath us.

    ``tree`` is the WHOLE query, kept so an unresolved projection can floor
    against every scope in it rather than against whatever local scope the
    recursion happened to bottom out in — see ``_conservative_floor``.
    ``strict`` turns that fallback into an error for the build-time deriver.

    ``shadowed`` is every qualifier in ``tree`` that must not resolve against
    the catalog (see ``_scope_source_names``). Computed once per call and
    carried unchanged through the recursion; ``_catalog_key`` consults it only
    where no scope binds the qualifier.

    ``placeholder_classes`` is the caller's resolved parameter map, empty for a
    surface that binds nothing. It is carried through the recursion because a
    parameter can be projected at any depth — inside a CTE or a derived table —
    and still reach the output.
    """

    snapshot: SchemaSnapshot
    sql_for_log: str
    depth: int
    seen: frozenset[int]
    tree: exp.Expr
    strict: bool
    shadowed: frozenset[str]
    placeholder_classes: Mapping[str, DataClass]


def _output_index(source: Scope, name: str) -> int | None:
    """Position of output column ``name`` within nested scope ``source``.

    Resolution is positional rather than by-name because a set operation takes
    its output NAMES from the first branch while drawing VALUES from every
    branch. Matching later branches by name would miss the branch that supplies
    a CRITICAL value under a different local alias, and under-redact.

    Unwraps ``exp.Union`` only — deliberately narrower than
    ``_union_select_branches``, which must handle ``exp.SetOperation`` because
    nothing above it can supply a fallback. Here an ``EXCEPT`` / ``INTERSECT``
    scope falls out of the loop as a non-Select and returns None, which the
    caller turns into the conservative floor. That is safe (a floor is never
    lower than the per-position answer), so widening this to ``SetOperation``
    would only trade over-redaction for precision — not a correctness fix, and
    it is not made here. Do NOT widen it without re-checking that
    ``_class_at_index`` still refuses to average away the right operand.
    """
    select = source.expression
    while isinstance(select, exp.Union):
        select = select.left
    if not isinstance(select, exp.Select):
        return None
    for i, proj in enumerate(select.selects):
        if proj.alias_or_name == name:
            return i
    return None


def _class_at_index(source: Scope, index: int, ctx: _ResolveCtx) -> DataClass | None:
    """Class of nested scope ``source``'s output column at ``index``.

    Returns None when the position cannot be resolved (depth exhausted, cycle,
    unexpanded star, or a shape we don't model) so the caller applies its own
    conservative fallback rather than inventing a permissive answer here.
    """
    if ctx.depth <= 0 or id(source) in ctx.seen:
        return None
    inner_ctx = replace(ctx, depth=ctx.depth - 1, seen=ctx.seen | {id(source)})
    if source.union_scopes:
        # ALL-OR-NOTHING. A set operation draws values from every branch, so a
        # branch we cannot resolve may be the one supplying the CRITICAL value.
        # Taking max() over only the branches that happened to resolve silently
        # drops it — a UNION of `category` (LOW) with an unresolvable deep chain
        # ending in `routing_number` returned CATEGORY/LOW, unmasked. Declining
        # outright hands the position to the caller's conservative floor, which
        # is the rule the top-level union path in resolve_output_classes already
        # follows.
        found: list[DataClass] = []
        for branch in source.union_scopes:
            dc = _class_at_index(branch, index, inner_ctx)
            if dc is None:
                return None
            found.append(dc)
        # `_combined_class`, not `max`: this position draws values from EVERY
        # branch, so two branches carrying different CRITICAL classes leave it
        # with no representative — see that helper.
        return _combined_class(found) if found else None
    select = source.expression
    if not isinstance(select, exp.Select) or index >= len(select.selects):
        return None
    return _resolve_projection(
        select.selects[index], source, inner_ctx, _build_alias_map(select)
    )


def _binding_scope(col: exp.Column, scope: Scope) -> Scope | None:
    """The scope whose FROM binds ``col.table``: its own, or an enclosing one.

    A correlated reference names a source of an ENCLOSING scope, so this walks
    outward as SQL does. Stopping at the column's own scope sent
    ``(SELECT dim_accounts.x)`` over ``FROM c AS dim_accounts`` to the
    same-named catalog table, returning a CRITICAL value at tier LOW. None when
    no scope on the chain binds it — a UNION branch is handed its union's
    scope, whose sources are not the branch's own.

    ``selected_sources``, NOT ``sources``: the latter lists every CTE visible
    to the scope whether or not its FROM reads it, so the walk stopped at an
    unread CTE ``d`` instead of the outer ``FROM core.dim_accounts AS d`` that
    SQL actually binds — and classified the routing number by the CTE.
    """
    enclosing: Scope | None = scope
    while enclosing is not None:
        if col.table in enclosing.selected_sources:
            return enclosing
        enclosing = enclosing.parent
    return None


def _source_scope_of(col: exp.Column, scope: Scope | None) -> Scope | None:
    """The CTE / derived-table Scope ``col`` reads from, or None if it reads a table.

    Split out from the resolution step (``_class_in_source_scope``) to make one
    invariant expressible by the caller:

        **A column whose table reference names a CTE or derived table is NEVER
        resolved against the catalog. Its class comes from inside that scope,
        or from the conservative floor — never from a same-named catalog
        table.**

    This is ordinary SQL semantics before it is a security rule: a CTE shadows a
    same-named base table, so resolving ``dim_accounts.account_type`` against
    ``core.dim_accounts`` is simply the wrong answer. It is *also* a leak, and
    was the one this split closes: when resolution inside the scope declined
    (depth exhausted), control used to fall through to ``_column_key``, which
    resolved the CTE name to a catalog row and returned that permissive class as
    a confident answer — so the decline never reached ``_conservative_floor``.
    Same root cause as the depth-exhaustion leak, through a different door.
    Returning the Scope here lets the caller distinguish "not a scope source"
    (fall through to the catalog) from "scope source we could not resolve"
    (decline, and let the floor answer).

    A CTE reference parses with ``db=''``, so ``_build_alias_map`` never
    registers it; resolving to the matching projection INSIDE the source is what
    keeps each output column's class its own instead of collapsing to one merge
    over every column in the query.
    """
    if scope is None:
        return None
    if col.table:
        binding = _binding_scope(col, scope)
        if binding is None:
            return None
        node, source = binding.selected_sources[col.table]
    else:
        # Unqualified column in a single-source SELECT: SQL semantics leave no
        # ambiguity about where it came from. Not a convenience — the build-time
        # deriver classifies model source WITHOUT running qualify(), so the
        # outer SELECT of a CTE-backed model (merchant_activity,
        # recurring_subscriptions) reaches here with col.table == "".
        #
        # ``selected_sources``, NOT ``sources``: the latter holds every CTE bound
        # by the WITH clause whether or not this SELECT reads it, so a
        # three-CTE model would look multi-source and never resolve. With two or
        # more genuinely selected sources the reference IS ambiguous, so we
        # decline and let the conservative fallback answer rather than guess.
        selected = scope.selected_sources
        if len(selected) != 1:
            return None
        node, source = next(iter(selected.values()))
    if node.args.get("pivots") or _renames_columns(node):
        # A pivot generates the names it exposes, and ``FROM t AS u(a, b)``
        # renames by position, so the projection of the same name inside the
        # source is not this column: ``u.account_type`` over ``t(routing_number,
        # account_type)`` is the routing number. Answering "not a scope source"
        # is safe only because ``_catalog_key`` refuses a non-Table binder too.
        return None
    # A real exp.Table (or nothing) — the catalog path handles it.
    return source if isinstance(source, Scope) else None


def _class_in_source_scope(
    col: exp.Column, source: Scope, ctx: _ResolveCtx
) -> DataClass | None:
    """Class of ``col`` as produced by the CTE / derived-table scope it reads from.

    None means "this scope could not answer" — never "look somewhere else". See
    ``_source_scope_of`` for the invariant that makes the difference load-bearing.
    """
    index = _output_index(source, col.name)
    if index is None:
        return None
    return _class_at_index(source, index, ctx)


def _subquery_scopes_by_select(scope: Scope) -> dict[int, Scope]:
    """``{id(SELECT expression): Scope}`` for every subquery nested under ``scope``.

    Lets a column that physically sits inside a scalar / ``IN`` subquery resolve
    against the subquery's OWN scope. Resolving it against the enclosing scope
    instead is what made ``reports.large_transactions.is_top_100`` unresolvable:
    its ``t.transaction_id IN (SELECT transaction_id FROM top_n)`` names a column
    that only the inner scope can see, while the outer scope has three selected
    sources and so declines as ambiguous.
    """
    out: dict[int, Scope] = {}
    stack = list(scope.subquery_scopes)
    while stack:
        s = stack.pop()
        out[id(s.expression)] = s
        stack.extend(s.subquery_scopes)
        stack.extend(s.union_scopes)
    return out


def _scope_of_column(
    col: exp.Column,
    proj_root: exp.Expr,
    scope: Scope | None,
    subscopes: dict[int, Scope],
) -> Scope | None:
    """The scope ``col`` belongs to: its nearest enclosing SELECT within ``proj_root``.

    Falls back to the projection's own scope when the column is not nested in a
    subquery, or when that subquery has no scope we can name.
    """
    node = col.parent
    while node is not None and node is not proj_root:
        if isinstance(node, exp.Select):
            return subscopes.get(id(node), scope)
        node = node.parent
    return scope


# Node types that stand in for "some set of columns we cannot enumerate".
# Neither carries an ``exp.Column`` child, so both used to reach the
# literal-expression branch of ``_resolve_projection`` and be answered
# AGGREGATE (LOW) with full confidence:
#
#   * ``exp.Columns`` — DuckDB's ``COLUMNS('regex')`` / ``COLUMNS(lambda c: …)``.
#     Parses as an opaque call over a string literal or lambda; sqlglot models
#     the ARGUMENT, never the columns it selects. ``COLUMNS('.*') FROM
#     core.dim_accounts`` expands to all 19 columns at runtime.
#   * ``exp.Star`` — a ``*`` that survived ``qualify()``. ``qualify`` expands
#     ``*`` against the schema snapshot, but it cannot expand one over a
#     ``PIVOT`` / ``UNPIVOT`` / ``SUMMARIZE`` source, whose output columns are
#     computed by DuckDB at execution time and are absent from the catalog. A
#     surviving Star means expansion FAILED — the loudest possible signal that
#     we do not know what this projection returns.
#
# ``COUNT(*)`` also holds a Star, but that one is not an expansion failure — see
# ``_has_uncounted_opaque``, which is what lets the counting-aggregate rule keep
# answering AGGREGATE for it.
_OPAQUE_PROJECTION_NODES: tuple[type[exp.Expr], ...] = (exp.Star, exp.Columns)


def _has_uncounted_opaque(inner: exp.Expr) -> bool:
    """True if ``inner`` holds an opaque node a counting aggregate cannot bound.

    Exactly one opaque node is bounded: an ``exp.Star`` sitting INSIDE a counting
    aggregate — the ``COUNT(*)`` / ``COUNT(t.*)`` row-count idiom. That star is
    not a failed ``qualify()`` expansion (``qualify`` never tries to expand it);
    it names no columns and expands to nothing, so the count really does destroy
    whatever it covered. Preserving it is load-bearing: it is why
    ``net_worth.account_count`` derives AGGREGATE instead of inheriting
    ``account_id``.

    Every other opaque node blocks the collapse:

      * ``exp.Columns`` anywhere — including as the count's own argument.
        ``COLUMNS(...)`` DISTRIBUTES rather than nests: ``COUNT(COLUMNS('a|b'))``
        becomes the two sibling projections ``COUNT(a), COUNT(b)``. One
        projection therefore yields N runtime output columns whose names lineage
        never produced, so a single confident class for it certifies columns we
        never saw.
      * ``exp.Star`` OUTSIDE a counting aggregate — a star ``qualify()`` FAILED
        to expand (a ``PIVOT`` / ``UNPIVOT`` / ``SUMMARIZE`` source). The count
        does not bound it, because it is not the count's argument.
    """
    return any(
        not (isinstance(node, exp.Star) and _within_counting_agg(node, inner))
        for node in inner.find_all(*_OPAQUE_PROJECTION_NODES)
    )


def _reads_a_pivot(col: exp.Column, col_scope: Scope | None) -> bool:
    """True if ``col``'s scope draws from a ``PIVOT`` / ``UNPIVOT`` source.

    A pivot's output columns are computed by DuckDB at execution time, so the
    catalog cannot say what one holds — only what its name would mean if the
    name were the catalog's. An ``UNPIVOT`` names its generated value column,
    and the author picks both that name and every arm feeding it::

        SELECT COUNT(*) FILTER (WHERE last_four IS NULL) AS c
        FROM core.dim_accounts
        UNPIVOT INCLUDE NULLS (
            last_four FOR arm IN (
                last_four, NULLIF(substr(routing_number, 1, 1), '0') AS d0, …))
        GROUP BY arm ORDER BY arm

    Listing the real ``last_four`` among the arms is what frees the bare name:
    the pivot consumes that column, so DuckDB stops suffixing the collision to
    ``last_four_1`` and the generated column answers to ``last_four``. It
    resolves against the catalog, its own scope is no CTE, and every check
    ``_capped_null_test`` had passed — while each row's value is whichever arm
    the author wrote. Ten arms recover a digit and nine such groups a routing
    number, so this is the alias exploit again with a pivot for the
    indirection.

    Deciding case-by-case would mean re-deriving each pivot output's provenance
    through ``exp.Pivot``'s field list; every wrong answer there is a value
    leak, while every wrong answer here is an over-mask. So the presence of a
    pivot anywhere in the column's scope declines the exemption, including for
    the honest ``IN (last_four, account_id)`` form whose count really is one
    bit per row. ``_OPAQUE_PROJECTION_NODES`` already takes this position for
    the ``Star`` a pivot source stops ``qualify()`` from expanding; this is the
    same reasoning reaching the one name that survives expansion.

    The scope searched is the one that BINDS ``col`` (``_binding_scope``), so a
    correlated reference is judged by the FROM it actually reads, not by the
    pivot-free subquery it sits in.
    """
    if col_scope is not None and col.table:
        col_scope = _binding_scope(col, col_scope) or col_scope
    root = col_scope.expression if col_scope is not None else col.root()
    return root.find(exp.Pivot) is not None


def _resolves_to_a_classified_catalog_column(
    col: exp.Column,
    inner: exp.Expr,
    scope: Scope | None,
    subscopes: dict[int, Scope],
    alias_map: dict[str, tuple[str, str]],
    ctx: _ResolveCtx,
) -> bool:
    """True if ``col``'s occurrence names a real catalog column with a known class.

    The IDENTITY half shared by every position-only exemption in this module
    (``_only_null_tested`` for a NULL test, ``_enclosing_counting_filter``
    for a pure-columns ``Count`` FILTER predicate, #440): a name that merely
    *looks* like a catalog column is not safe to drop just because of where it
    sits. Extracted from ``_capped_null_test`` — which keeps its own name and
    docstring for the null-test caller, since the reconstruction it worked out
    is worth reading in that context — but the check itself has nothing to do
    with nullity, only with whether THIS occurrence's name can be trusted:

      * it resolves inside a CTE or derived-table scope (``_source_scope_of``),
        where the projection behind the name may be any expression;
      * its scope draws from a ``PIVOT`` / ``UNPIVOT`` source
        (``_reads_a_pivot``), whose output columns DuckDB computes at execution
        time — a generated column may ANSWER to a catalog name while holding
        the author's expression;
      * ``_column_key`` cannot name it at all — an unresolvable reference must
        keep reaching ``_conservative_floor``, not be quietly dropped;
      * the key resolves but carries no class, which is a coverage gap and the
        floor's business, not a licence to exempt.
    """
    col_scope = _scope_of_column(col, inner, scope, subscopes)
    if _source_scope_of(col, col_scope) is not None:
        return False
    if _reads_a_pivot(col, col_scope):
        return False
    key = _catalog_key(col, col_scope, alias_map, ctx.snapshot, ctx.shadowed)
    return key is not None and _class_of_key(key) is not None


def _capped_null_test(
    col: exp.Column,
    inner: exp.Expr,
    scope: Scope | None,
    subscopes: dict[int, Scope],
    alias_map: dict[str, tuple[str, str]],
    ctx: _ResolveCtx,
) -> bool:
    """True if ``col`` is a NULL test whose one-bit cap actually holds.

    ``_only_null_tested`` answers a question about POSITION; this adds the
    question about IDENTITY, and the cap needs both. "One answer per row per
    column" is a statement about a *base column* — an alias is a name for an
    arbitrary expression, and the author picks the expression:

        WITH t AS (SELECT NULLIF(substr(routing_number, 1, 1), '0') AS d …)
        SELECT SUM(CASE WHEN d IS NULL THEN 1 ELSE 0 END) …

    ``d IS NULL`` is spelled as nullity and means ``substr(…) = '0'``. The cap
    becomes one bit per LITERAL THE AUTHOR CHOSE rather than one per column, and
    ninety such projections recover a routing number from a single query — the
    very reconstruction the nullity narrowing was supposed to close, one
    indirection away. A review caught it; the position test alone cannot.

    So the occurrence must resolve, HERE, to a catalog column with a known
    class. Four failures are all treated the same, because each leaves the
    identity unestablished rather than establishing a safe one:

      * it resolves inside a CTE or derived-table scope (``_source_scope_of``),
        where the projection behind the name may be any expression;
      * its scope draws from a ``PIVOT`` / ``UNPIVOT`` source
        (``_reads_a_pivot``), whose output columns DuckDB computes at execution
        time — a generated column may ANSWER to a catalog name while holding
        the author's expression;
      * ``_column_key`` cannot name it at all — an unresolvable reference must
        keep reaching ``_conservative_floor``, not be quietly dropped;
      * the key resolves but carries no class, which is a coverage gap and the
        floor's business, not a licence to exempt.

    This is deliberately conservative about one honest case: a plain
    ``SELECT routing_number AS d`` passed through a CTE really is a base column,
    and its null test really is capped, but proving that means classifying the
    CTE's own projection first. It masks instead — which is exactly what it did
    before this rule existed, so nothing regresses.

    It is deliberately PERMISSIVE about one dishonest case, which is the more
    important half to know about: this establishes that the occurrence names a
    catalog column, NOT that the row reaching it came from that table. An outer
    join's optional side is a catalog column whose NULLness is the ``ON``
    predicate's answer — see :func:`_only_null_tested` for the worked example
    and for why it is not closed here.
    """
    return _resolves_to_a_classified_catalog_column(
        col, inner, scope, subscopes, alias_map, ctx
    )


def _counting_filter_predicate_is_exemptable(
    filt: exp.Filter,
    inner: exp.Expr,
    scope: Scope | None,
    subscopes: dict[int, Scope],
    alias_map: dict[str, tuple[str, str]],
    ctx: _ResolveCtx,
) -> bool:
    """True if EVERY column in ``filt``'s predicate is safe to drop from ``cols``.

    Answered ONCE for the WHOLE predicate, not per occurrence — the follow-up
    fix to #440's own follow-up fix. Judging identity per column let one side
    passing rescue an unrelated side that had none: `last_four = t.g`, where
    `t.g` reads a derived table's `'1234' AS g`, dropped `last_four` alone (it
    resolves via ``_resolves_to_a_classified_catalog_column``; `t.g` doesn't)
    and left `t.g` to resolve to `AGGREGATE` through its own projection — a
    caller's literal, hoisted one hop into a derived table instead of written
    inline or bound, reaching the output as an unmasked count. That is the
    reconstruction oracle #562 fenced off, reopened through this path.

    Two conditions, both whole-predicate, both required:

      * ``_filter_predicate_is_pure_columns`` — no literal, no bound
        placeholder ANYWHERE in the predicate.
      * Every ``exp.Column`` the predicate contains independently resolves to
        a classified catalog column (``_resolves_to_a_classified_catalog_column``,
        the same identity check the null-test path uses). One column failing
        means the predicate answers False for ALL of its columns — nothing in
        it drops, exactly as a plain WHERE column would not have been exempt
        from anything to begin with.
    """
    predicate = filt.args.get("expression")
    if predicate is None or not _filter_predicate_is_pure_columns(filt):
        return False
    return all(
        _resolves_to_a_classified_catalog_column(
            col, inner, scope, subscopes, alias_map, ctx
        )
        for col in predicate.find_all(exp.Column)
    )


def _resolve_projection(
    proj: exp.Expr,
    scope: Scope | None,
    ctx: _ResolveCtx,
    alias_map: dict[str, tuple[str, str]],
) -> DataClass | None:
    """Class of ``proj``, or None when any part of it cannot be resolved.

    Declining (rather than answering with a local conservative floor) is what
    keeps the nested path safe: only the caller at the OUTERMOST projection —
    which owns the ``WITH`` subtree and therefore a scope containing catalog
    columns — is allowed to convert "unresolved" into a tier. See
    ``_conservative_floor``.

    ``scope`` is the projection's sqlglot Scope, which resolves CTE and
    derived-table sources; it is None only when scope analysis failed, in which
    case resolution degrades to the alias-map-only behaviour.
    """
    snapshot = ctx.snapshot
    sql_for_log = ctx.sql_for_log
    inner = proj.unalias() if isinstance(proj, exp.Alias) else proj

    # THE ORDERING INVARIANT: the opaque-node veto runs FIRST — before the
    # counting-aggregate collapse and before the per-column path. A projection
    # holding an opaque node that no counting aggregate bounds is one we cannot
    # decompose, so it can never be answered with a confident class by ANY rule
    # below; it declines here and the outermost caller supplies the conservative
    # floor.
    #
    # Both downstream rules answer wrongly without this, for the same reason —
    # an opaque node carries no ``exp.Column`` child, and each rule reads that
    # absence of evidence as proof:
    #
    #   * The counting-aggregate guard ("every exp.Column is inside a count")
    #     passes VACUOUSLY: `find_all` yields nothing, `any(...)` over nothing is
    #     False, `not False` is True. `COUNT(COLUMNS('routing.*'))` and
    #     `COUNT(*) || first(COLUMNS('routing.*'))` collapsed to AGGREGATE (LOW)
    #     and returned the real routing number in the clear.
    #   * The per-column loop answers from whatever it CAN see:
    #     `COUNT(account_id) || COLUMNS('routing.*')` would take `account_id`'s
    #     RECORD_ID (LOW) and publish it over the columns COLUMNS(...) expands
    #     to.
    #
    # `_has_uncounted_opaque` carries the one exception — the `COUNT(*)` idiom,
    # whose Star a count genuinely does bound.
    if _has_uncounted_opaque(inner):
        return None

    # A projected placeholder is a VALUE, not a literal: the caller binds it, and
    # its class is the one `resolve_placeholder_classes` already resolved from the
    # column it is compared against. A projection returning one returns whatever
    # was bound, so it is classified here alongside the columns rather than by a
    # second rule downstream — `SELECT $acct AS acct … WHERE routing_number =
    # $acct` returned the supplied routing number in the clear.
    #
    # Gathered BEFORE the counting-aggregate rule, which asks only about
    # `exp.Column` nodes and so passes VACUOUSLY over a projection whose other
    # content is a placeholder: `COUNT(*) || $acct` has no column, `any` over
    # nothing is False, and the projection collapsed to AGGREGATE beside a row
    # count. Same shape of vacuous pass as the opaque-node veto above.
    bound: list[DataClass] = []
    #
    # The null-test exemption needs no identity check here, unlike the column
    # loop below: a placeholder IS the value the caller bound, so there is no
    # alias indirection to smuggle an expression behind. `NULLIF($acct, 'x') IS
    # NULL` fails the position test anyway — the placeholder's own parent is the
    # NULLIF, not the Is.
    for node in inner.find_all(*PLACEHOLDER_NODES):
        if _within_counting_agg(node, inner) or _only_null_tested(node, inner):
            continue
        # A positional `?` names nothing, so no map can answer for it; a named one
        # absent from the map was never declared. Both fail closed.
        found = ctx.placeholder_classes.get(placeholder_name(node))
        bound.append(FAIL_CLOSED_CLASS if found is None else found)

    # Built only when the projection actually nests a SELECT (a scalar or IN
    # subquery); the common case pays nothing. Built BEFORE the column list
    # because the null-test exemption below needs to resolve each occurrence,
    # and resolving needs the subquery scopes.
    subscopes: dict[int, Scope] = (
        _subquery_scopes_by_select(scope)
        if scope is not None and inner.find(exp.Select) is not None
        else {}
    )

    # Columns whose value can reach the output. An occurrence only NULL-tested
    # inside a condition is dropped here, ONCE, so every rule below reads the
    # same list — two notions of "which columns count" beside each other is how
    # the vacuous passes above got in.
    #
    # Both halves of the guard are load-bearing: `_only_null_tested` answers
    # where the occurrence sits, `_capped_null_test` answers what it names. The
    # position alone is not enough — an alias over `NULLIF(...)` is a nullity
    # test in spelling only, and dropping it reopened the reconstruction this
    # whole rule exists to prevent.
    #
    # The second clause is #440's fix, built the same way but answered ONCE
    # for the WHOLE predicate rather than per column: a column reaching
    # `inner` only through a pure-columns `Count` FILTER predicate is dropped
    # here too, but only when `_counting_filter_predicate_is_exemptable` finds
    # EVERY column in that predicate resolves to a classified catalog column.
    # Answering per occurrence — the first cut of this fix — let one side
    # passing identity rescue an unrelated side that had none: `last_four =
    # t.g`, where `t.g` reads a derived table's `'1234' AS g`, dropped
    # `last_four` alone and left `t.g` to resolve to `AGGREGATE` through its
    # own projection, publishing the caller's literal comparand as an
    # unmasked count. The whole-predicate answer closes that: `t.g` failing
    # identity means NEITHER side of `last_four = t.g` drops.
    cols = [
        c
        for c in inner.find_all(exp.Column)
        if not (
            _only_null_tested(c, inner)
            and _capped_null_test(c, inner, scope, subscopes, alias_map, ctx)
        )
        and not (
            (enclosing_filter := _enclosing_counting_filter(c, inner)) is not None
            and _counting_filter_predicate_is_exemptable(
                enclosing_filter, inner, scope, subscopes, alias_map, ctx
            )
        )
    ]

    # A counting aggregate at the projection's TOP level collapses values to a
    # count — but it only governs the projection when EVERY column reference is
    # itself inside a counting aggregate (e.g. COUNT(DISTINCT account_id) → LOW).
    # A column that surfaces ALONGSIDE the count (COUNT(*) + account_id) returns
    # its value directly, so the count must NOT suppress it; fall through to
    # classify by that column. A count inside a scalar subquery
    # (`(SELECT COUNT(*) FROM t) + amount`) never governs — its tier still comes
    # from the co-referenced columns (here, `amount`).
    if (
        any(
            isinstance(n, _COUNTING_AGGS) and not _within_subquery(n, inner)
            for n in inner.find_all(exp.AggFunc)
        )
        and not any(not _within_counting_agg(c, inner) for c in cols)
        and not bound
    ):
        return DataClass.AGGREGATE

    if not cols:
        # THE INVARIANT: a projection is classified LOW only when we positively
        # established what it is. "No surfacing exp.Column" is NOT that proof —
        # it conflates a genuine literal with an expression we could not
        # decompose, and the two must not share an answer.
        #
        # Reaching here with an emptied `cols` IS that proof in one further
        # case: every column was dropped by the null-test guard, which is a
        # positive finding about each occurrence — it resolved to a known
        # catalog column AND sits as the operand of a NULL test inside a
        # condition, so it yields one bit, capped except on an outer join's
        # optional side (`_only_null_tested`). That is why the guard resolves
        # before it drops (`_capped_null_test`): a drop keyed on position alone
        # would empty this list for occurrences nothing was ever established
        # about, and this branch would read that silence as proof. It did — a
        # `routing_number` alias past `_MAX_SCOPE_DEPTH` answered AGGREGATE
        # while the same projection without the null test answered UNRESOLVED.
        #
        # The opacity gate is `_has_uncounted_opaque` above, and it is the ONLY
        # one: reaching this line already proves every opaque node here is a
        # Star a counting aggregate bounds. Re-testing "is there a Star
        # anywhere" would decline exactly the case that gate deliberately
        # allowed — it is how `(SELECT COUNT(*) FROM t) + 1`, which the
        # counting-aggregate branch above declines to govern because the count
        # sits in a subquery, fell through to here and masked a plain number.
        # Two predicates answering "is this opaque" by different rules is the
        # bug; keep the precise one and let it stand alone.
        #
        # A bound placeholder is the one thing here that is neither a literal nor
        # a column, so it answers for the projection when nothing else can.
        return _combined_class(bound) if bound else DataClass.AGGREGATE

    classes: list[DataClass] = []
    for col in cols:
        col_scope = _scope_of_column(col, inner, scope, subscopes)
        source_scope = _source_scope_of(col, col_scope)
        if source_scope is not None:
            # INVARIANT: a CTE / derived-table column resolves INSIDE that
            # source or not at all — never against the catalog. Declining here
            # (rather than falling through to _column_key) is the whole point:
            # the catalog holds a same-named table whose class is unrelated, and
            # answering from it converts this decline into a confident, wrong,
            # usually more permissive class. Fall to the conservative floor.
            dc_scope = _class_in_source_scope(col, source_scope, ctx)
            if dc_scope is None:
                return None
            classes.append(dc_scope)
            continue
        key = _catalog_key(col, col_scope, alias_map, snapshot, ctx.shadowed)
        if key is None:
            return None  # unresolvable — the outermost caller supplies the floor
        dc = _class_of_key(key)
        if dc is None:
            return _coverage_gap_class(key, sql_for_log)
        classes.append(dc)

    # Value-preserving agg or plain expression: highest-tier referenced class —
    # via `_combined_class`, because the projected value is derived from ALL of
    # these columns, and two different CRITICAL classes cannot stand in for each
    # other (`last_four || routing_number` must not take the partial mask). Any
    # bound placeholder joins them: `account_id || $acct` returns both values.
    return _combined_class(classes + bound)


def _classify_projection(
    proj: exp.Expr,
    scope: Scope | None,
    ctx: _ResolveCtx,
    alias_map: dict[str, tuple[str, str]],
) -> DataClass:
    """Outermost entry point: always answers, converting "unresolved" to a tier.

    This is the ONLY place allowed to make that conversion — ``proj`` belongs to
    a top-level branch, so ``ctx.tree`` spans every catalog column the query can
    touch.
    """
    dc = _resolve_projection(proj, scope, ctx, alias_map)
    if dc is not None:
        return dc
    if ctx.strict:
        # The alias is a SQL identifier, not row data — safe to surface.
        raise UnresolvedProjectionError(
            f"projection {proj.alias_or_name or '<unnamed>'!r} is not resolvable "
            "from source; strict mode forbids the conservative fallback"
        )
    return _conservative_floor(ctx.tree, ctx.snapshot, ctx.sql_for_log)


def _union_select_branches(node: exp.Expr) -> list[exp.Select]:
    """Top-level SELECT branches a set operation can draw output VALUES from.

    A plain SELECT returns ``[self]``. The set operations split by value
    provenance, NOT by a shared base class — on sqlglot 30.8.0 ``exp.Except``
    and ``exp.Intersect`` do NOT subclass ``exp.Union``; all three subclass
    ``exp.SetOperation``. (An earlier revision of this docstring asserted the
    common-``Union`` hierarchy; it is false, and dispatching on ``exp.Union``
    alone silently dropped branches — see below.)

    - ``UNION`` / ``UNION ALL`` draw values from BOTH branches, so both are
      returned and each output position is classified across all of them. The
      result takes the first branch's column NAMES but its VALUES come from
      every branch by position, so classifying only the first would let a
      CRITICAL column in a later branch leak.
    - ``INTERSECT`` likewise draws from BOTH branches. A row survives an
      INTERSECT only when the value is present on *both* sides, so the value it
      returns is the right operand's value just as much as the left's:
      ``SELECT '021000021' AS v INTERSECT SELECT routing_number FROM
      core.dim_accounts`` returns a real routing number, and classifying it from
      the left branch alone calls it ``AGGREGATE`` and publishes it unmasked.
    - ``EXCEPT`` alone emits rows drawn from the LEFT branch only (the right
      operand filters, it does not contribute values), so only the left branch
      is returned.

    Recursing on ``node.left`` also matters for correctness, not just clarity:
    ``tree.find(exp.Select)`` walks breadth-first, so for
    ``(A UNION B) EXCEPT C`` it returns C — the wrong branch entirely, taking
    output names and classes from the operand that contributes no values while
    A and B go unclassified.
    """
    if isinstance(node, (exp.Union, exp.Intersect)):
        return _union_select_branches(node.left) + _union_select_branches(node.right)
    if isinstance(node, exp.SetOperation):  # EXCEPT — left values only
        return _union_select_branches(node.left)
    if isinstance(node, exp.Select):
        return [node]
    if isinstance(node, exp.Subquery):  # parenthesised operand, e.g. (A UNION B)
        return _union_select_branches(node.this)
    inner = node.find(exp.Select)
    return [inner] if inner is not None else []


def _branch_scopes(tree: exp.Expr, branches: list[exp.Select]) -> list[Scope | None]:
    """Each branch SELECT's sqlglot Scope, positionally aligned with ``branches``.

    A None entry means scope analysis could not describe that branch; the
    classifier then degrades to alias-map-only resolution — the pre-existing,
    strictly more conservative behaviour — rather than failing the query.
    """
    try:
        root = build_scope(tree)
    except Exception as e:  # sqlglot raises untyped errors on exotic ASTs
        # Identifier-free: the exception text can carry SQL fragments (PII).
        logger.debug(f"sql_lineage: scope analysis unavailable ({type(e).__name__})")
        return [None] * len(branches)
    if root is None:
        return [None] * len(branches)
    by_expression = {id(scope.expression): scope for scope in root.traverse()}
    return [by_expression.get(id(sel)) for sel in branches]


def resolve_output_classes(
    tree: exp.Expr,
    snapshot: SchemaSnapshot,
    sql_for_log: str = "",
    strict: bool = False,
    *,
    placeholder_classes: Mapping[str, DataClass] | None = None,
) -> dict[str, DataClass]:
    """Map each output column name (insertion-ordered) to its DataClass.

    Output names come from the first branch (SQL semantics). For set operations
    each output position is classified across ALL branches and combined by max
    tier, so a CRITICAL column in any branch masks that position.

    ``strict`` raises ``UnresolvedProjectionError`` instead of taking the
    conservative fallback. The runtime ``sql_query`` path leaves it False — a
    user query must never be refused over an expression lineage cannot model.
    The build-time report-class deriver sets it True, because a derived class
    map that quietly absorbed a fallback is not the verified artifact it claims
    to be.

    ``placeholder_classes`` maps each declared parameter to the class
    :func:`resolve_placeholder_classes` resolved for it, so a *projected*
    parameter is classified from what the caller binds. Omit it on a surface that
    binds no parameters (ad-hoc ``sql_query``, the build-time deriver over model
    SQL): every placeholder then fails closed, which is the honest answer for a
    query that cannot execute at all without a binding. Handling this here rather
    than in the caller is what makes one traversal cover every shape a parameter
    can reach the output through — a later set-operation branch, a derived table,
    a CTE — instead of a second rule re-deriving output positions beside this one.
    """
    branches = _union_select_branches(tree)
    if not branches:
        raise SqlSchemaError("Query has no SELECT projection")
    scopes = _branch_scopes(tree, branches)
    ctx = _ResolveCtx(
        snapshot=snapshot,
        sql_for_log=sql_for_log,
        depth=_MAX_SCOPE_DEPTH,
        seen=frozenset(),
        tree=tree,
        strict=strict,
        shadowed=_scope_source_names(tree),
        placeholder_classes=placeholder_classes or {},
    )
    # Alias scope is per-branch: a UNION may reuse one alias for different
    # tables across branches (legal SQL), so a tree-wide map (last-write-wins)
    # would resolve a branch's column against the wrong table and under-redact.
    per_branch: list[list[DataClass]] = [
        [
            _classify_projection(proj, scope, ctx, _build_alias_map(sel))
            for proj in sel.selects
        ]
        for sel, scope in zip(branches, scopes, strict=True)
    ]
    out: dict[str, DataClass] = {}
    for i, proj in enumerate(branches[0].selects):
        # Unaliased expressions (e.g. MIN(account_id)) yield "" from
        # alias_or_name; a positional suffix keeps each one a distinct key so
        # two unnamed projections don't collide (the second overwriting the
        # first would drop a class and weaken sql_query's position-aligned
        # fallback). The suffix preserves the projection's positional order.
        name = proj.alias_or_name or f"?_{i}"
        candidates = [b[i] for b in per_branch if i < len(b)]
        # `_combined_class`, not `max`: this output position receives rows from
        # every branch, so branches carrying different CRITICAL classes leave it
        # with no representative — see that helper.
        out[name] = _combined_class(candidates) if candidates else DataClass.AGGREGATE
    return out


# What a pivot's value list may hold for its column names to be the caller's text.
_PIVOT_LISTED_VALUE_NODES = (
    exp.Literal,
    exp.Tuple,
    exp.Neg,
    exp.Paren,
    exp.Boolean,
    exp.Null,
)


def _lists_its_values(entry: exp.Expr) -> bool:
    """True when a pivot entry is ``<expr> IN (<constants>)`` and nothing more."""
    return (
        isinstance(entry, exp.In)
        and bool(entry.expressions)
        and not _has_args(entry, {"this", "expressions"})
        and all(
            isinstance(node, _PIVOT_LISTED_VALUE_NODES)
            for value in entry.expressions
            for node in value.walk()
        )
    )


def _pivot_name_probe(pivot: exp.Pivot, entries: list[exp.Expr]) -> exp.Select | None:
    """``SELECT <entries> FROM <the pivot's source>``, under the CTEs the pivot sees.

    None when those CTEs cannot be restated faithfully. A pivot inside a CTE
    sees only the CTEs written before it, so a later one sharing a catalog
    table's name must not answer for that table. Recursive visibility and a
    name defined at two nesting levels are refused, not modeled.
    """
    levels: list[list[exp.Expr]] = []
    child: exp.Expr = pivot
    climbed: exp.Expr | None = None
    node = pivot.parent
    while node is not None:
        if isinstance(node, exp.With) and isinstance(child, exp.CTE):
            if node.args.get("recursive"):
                return None
            # By identity: `list.index` compares structurally and finds a twin.
            position = next(i for i, cte in enumerate(node.expressions) if cte is child)
            levels.append(node.expressions[:position])
            climbed = node
        else:
            enclosing = node.args.get("with_")
            if isinstance(enclosing, exp.With) and enclosing is not climbed:
                levels.append(enclosing.expressions)
        child, node = node, node.parent
    ctes = [cte for level in reversed(levels) for cte in level]
    names = [cte.alias_or_name.lower() for cte in ctes]
    if len(set(names)) != len(names):
        return None
    probe = exp.select(
        *(exp.alias_(entry.copy(), f"n{i}") for i, entry in enumerate(entries))
    ).from_(pivot.this.copy())
    if ctes:
        probe.set("with_", exp.With(expressions=[cte.copy() for cte in ctes]))
    return probe


def pivot_names_a_masked_value(
    tree: exp.Expr, snapshot: SchemaSnapshot, sql_for_log: str = ""
) -> bool:
    """True when a PIVOT in ``tree`` may name a result column after a masked value.

    DuckDB names a pivot's output columns after the stored values of what it
    pivots on. Redaction masks values and never keys, so a name is returned as
    stored. A pivot may therefore draw its names from two places only: a value
    list the caller wrote, or an expression lineage positively resolves to
    classes that pass through unmasked. Everything else answers True, including
    a pivot this function cannot model.
    """
    for pivot in tree.find_all(exp.Pivot):
        if pivot.args.get("unpivot"):
            # An unpivot's names are the caller's; its values are classified.
            continue
        # `FROM t PIVOT (… FOR x IN (…))` keeps its entries in `fields`;
        # `PIVOT t ON x` keeps them in `expressions`.
        standard = pivot.this is None
        entries = pivot.args.get("fields") if standard else pivot.expressions
        if not entries:
            return True
        unlisted = [entry for entry in entries if not _lists_its_values(entry)]
        if not unlisted:
            continue
        # The probe below needs a source to select from; this form carries none.
        if standard:
            return True
        try:
            probe = _pivot_name_probe(pivot, unlisted)
            if probe is None:
                return True
            # A value list that is not constants supplies the names itself, and
            # the probe reads it along with the entry. Strict: an entry lineage
            # cannot resolve is refused, not floored.
            classes = resolve_output_classes(
                expand_star(probe, snapshot), snapshot, sql_for_log, strict=True
            )
        except (
            Exception
        ):  # sqlglot raises untyped errors on exotic ASTs; any failure refuses
            return True
        if any(
            mask_strength(data_class) is not MaskStrength.PASSTHROUGH
            for data_class in classes.values()
        ):
            return True
    return False


def is_data_query(tree: exp.Expr) -> bool:
    """True for row-returning queries (SELECT / set operations).

    False for DESCRIBE / SHOW, whose output is schema text, not classified row
    data — callers route those past the lineage gate and treat them as LOW.
    Also False for PRAGMA and EXPLAIN, which :func:`is_metadata_query` likewise
    rejects, so they reach neither path and are refused.

    Must test ``exp.SetOperation``, not ``exp.Union``: on sqlglot 30.8.0
    ``exp.Except`` / ``exp.Intersect`` are siblings of ``exp.Union`` under
    ``SetOperation``, so a bare ``exp.Union`` check answered False for a
    top-level ``EXCEPT`` / ``INTERSECT`` and routed a row-returning query down
    the metadata path — skipping BOTH the schema allowlist and CRITICAL
    masking. ``SELECT routing_number FROM core.dim_accounts EXCEPT SELECT …``
    returned the routing number in the clear at LOW.
    """
    return isinstance(tree, (exp.Select, exp.SetOperation))


def is_metadata_query(tree: exp.Expr) -> bool:
    """True for DESCRIBE / SHOW — and nothing else.

    The complement of :func:`is_data_query` is NOT a safe test for "this is
    metadata". Callers run metadata statements unclassified at LOW, so reading
    "not a SELECT" as "safe to execute raw" makes every expression kind sqlglot
    can produce a potential unredacted read — the door a top-level ``EXCEPT``
    and a ``;``-separated ``Block`` each walked through. This allowlist is the
    positive test callers need so an unrecognized tree fails closed.

    The membership rule is one line: **a statement is admissible only if the
    schema gate can resolve every table it names, and its answer is schema
    text.** A ``DESCRIBE`` of a plain table qualifies; ``exp.Show`` names no
    table, or one schema, so there is nothing else to resolve.

    ``exp.Describe`` alone is not that test. DuckDB also describes a query, a
    subquery, a bare ``PIVOT`` or a ``SUMMARIZE`` by binding it, and a pivot
    names its output columns after the stored values of the pivoted column —
    so the "schema" of ``DESCRIBE (PIVOT t ON routing_number ...)`` was every
    routing number, unmasked at LOW and ahead of the consent gate. Only the
    target shape separates the two, so only a plain table is admitted.

    ``exp.Pragma`` and ``exp.Command`` (which is what a DuckDB ``EXPLAIN``
    becomes — sqlglot has no EXPLAIN node — and also what every statement
    sqlglot cannot parse becomes) are deliberately NOT admitted, because they
    fail that rule in the most dangerous way: they reference tables while
    hiding them. A pragma's target is a string literal inside an
    ``exp.Anonymous`` call; an EXPLAIN's whole payload stays unparsed. Either
    way ``find_all(exp.Table)`` returns nothing and the gate passes without
    having examined anything.

    Neither was theoretical. ``PRAGMA storage_info`` reports per-segment min/max
    statistics — for a VARCHAR, a cleartext prefix of the stored values — and
    returned a CRITICAL routing number's first eight digits unmasked at LOW,
    against a schema ``SELECT`` refuses. ``EXPLAIN ANALYZE`` *executes* its
    inner query, reaching ``raw``/``prep`` and returning their column names and
    row counts. No allowlist of pragma or command names fixes either: the
    defect is that the target is invisible, not that the verb is unrecognized.
    """
    if isinstance(tree, exp.Describe):
        return _is_plain_table(tree.this) and not _has_args(tree, {"this", "kind"})
    if isinstance(tree, exp.Show):
        source = tree.args.get("from_")
        return source is None or _is_plain_table(source)
    return False


def _has_args(node: exp.Expr, allowed: set[str]) -> bool:
    """True when ``node`` sets any argument outside ``allowed``."""
    return any(value for key, value in node.args.items() if key not in allowed)


def _is_plain_table(node: object) -> bool:
    """True for a bare, optionally qualified table name and nothing more.

    An allowlist of arguments, not a list of known decorations: a pivot, an
    alias, a sample or whatever sqlglot attaches next must fail closed.
    """
    return (
        isinstance(node, exp.Table)
        and isinstance(node.this, exp.Identifier)
        and not _has_args(node, {"this", "db", "catalog"})
    )


def is_multi_statement(tree: exp.Expr) -> bool:
    """True when ``tree`` holds more than one real statement.

    sqlglot parses ``SELECT 1; SELECT 2`` into a single ``exp.Block``. DuckDB
    executes such a string and returns the LAST statement's rows, while every
    classifier here reads the first — so a trailing statement can return
    columns the class map never saw. Callers must refuse these before any
    classification decision.

    A ``Block`` alone is not the signal: sqlglot also builds one for a lone
    statement with a trailing ``; -- comment`` (tail is an ``exp.Semicolon``
    carrying the comment) or a doubled ``;;`` (tail is ``None``). Both are one
    statement written the ordinary way, so count the real statements instead.
    """
    return isinstance(tree, exp.Block) and len(_block_statements(tree)) > 1


def tables_outside_schemas(
    tree: exp.Expr, snapshot: SchemaSnapshot, allowed: frozenset[str]
) -> list[str]:
    """Return table references that resolve to a schema outside ``allowed``.

    Schema-qualified tables are checked directly; unqualified tables are
    resolved by name against the snapshot. CTE references (names bound by a
    ``WITH`` clause) are not real tables and are skipped. Anything resolving to
    a disallowed schema — or to no allowed schema at all — is returned so the
    caller can refuse the query before any masking decision. This is what makes
    the masking guarantee sound: every queryable column lives in a classified
    schema.

    Identifiers are compared case-insensitively, because DuckDB resolves them
    that way — case-preserving, but matched without regard to case, and quoting
    does not change that. Callers must not rely on having normalized the tree
    first: the data path happens to pass a qualified tree (``expand_star``
    lowercases on the way through), but the metadata path passes the tree
    exactly as parsed, so the caller's own casing survives to here. Comparing
    that raw casing against a lowercase allowlist refused
    ``DESCRIBE CORE.dim_accounts`` while ``SELECT ... FROM CORE.dim_accounts``
    was allowed — the same table, admitted by one spelling and refused by
    another. Normalizing in this one place keeps both callers honest.
    """
    known_by_name: dict[str, set[str]] = {}
    for schema, table, _col in snapshot.columns:
        known_by_name.setdefault(table.lower(), set()).add(schema.lower())
    allowed = frozenset(a.lower() for a in allowed)
    cte_names = {cte.alias_or_name.lower() for cte in tree.find_all(exp.CTE)}
    bad: list[str] = []
    for tbl in tree.find_all(exp.Table):
        schema = tbl.db.lower()
        name = tbl.name.lower()
        if not schema and name in cte_names:
            continue
        if schema:
            if schema not in allowed:
                bad.append(f"{schema}.{name}")
        elif not (known_by_name.get(name, set()) & allowed):
            bad.append(name)
    return bad


# The comparison shapes a parameter's class can be read off. A positive
# allowlist, not "anything that isn't an expression": a placeholder somewhere
# this module has not reasoned about must land on FAIL_CLOSED_CLASS, the same
# way ``is_metadata_query`` refuses to be the complement of ``is_data_query``.
_PLACEHOLDER_COMPARISONS: tuple[type[exp.Binary], ...] = (
    exp.EQ,
    exp.NEQ,
    exp.GT,
    exp.GTE,
    exp.LT,
    exp.LTE,
    exp.Like,
    exp.ILike,
)


# `$name` parses to TWO different node types depending on whether SQLMesh has
# been imported into the process. Bare sqlglot yields `Placeholder(this="name")`;
# SQLMesh's dialect extensions rewrite the tokenizer so the same text yields
# `Parameter(this=Var(this="name"))` — its macro-parameter syntax. MoneyBin
# imports SQLMesh on several paths (transform, doctor, `sqlmesh_context`), so
# which shape a given process sees depends on import order, and matching only one
# would make every parameter resolve UNRESOLVED in half the processes — and move
# the drift fingerprint with it, flipping match/mismatch on import order alone.
PLACEHOLDER_NODES: tuple[type[exp.Expr], ...] = (exp.Placeholder, exp.Parameter)


def placeholder_name(node: exp.Expr) -> str:
    """The parameter name behind either ``$name`` parse shape.

    Empty for a positional ``?``, which carries no name at all. Public because
    the provenance renderer walks the same two node shapes to decide what to
    substitute — two spellings of this rule would desync on the next dialect
    quirk.
    """
    inner = node.this
    # `Placeholder` carries the bare name; `Parameter` wraps it in a `Var`.
    if isinstance(inner, exp.Var):
        return inner.name
    return str(inner or "")


def _compared_column(placeholder: exp.Expr) -> exp.Column | None:
    """The one column ``placeholder`` is directly compared against, if any.

    "Directly" is the whole rule. ``WHERE date_part('year', txn_date) = $year``
    compares against an *expression* that happens to contain a column, and
    ``$year`` is not a transaction date — reading the class off ``txn_date``
    there would attach a class to a value it does not describe. Only a bare
    ``exp.Column`` on the other side resolves.
    """
    parent = placeholder.parent
    if isinstance(parent, _PLACEHOLDER_COMPARISONS):
        other = parent.right if parent.left is placeholder else parent.left
        return other if isinstance(other, exp.Column) else None
    # `col IN ($a, $b)` and `col BETWEEN $lo AND $hi` both hang their operands
    # off a node whose `this` is the compared column.
    if isinstance(parent, (exp.In, exp.Between)):
        return parent.this if isinstance(parent.this, exp.Column) else None
    return None


def _is_row_count_position(placeholder: exp.Expr) -> bool:
    """Whether ``placeholder`` binds a row count rather than a value.

    ``LIMIT $top`` / ``OFFSET $skip`` bound how many rows come back; neither can
    carry a column's data, so classifying them ``UNRESOLVED`` over-classifies the
    one parameter shape every built-in already declares ``AGGREGATE``
    (``large_transactions``, ``merchant_activity``). This is a *positional*
    exemption, not "a placeholder outside a comparison is safe": anywhere a bound
    value could echo a column — inside a function argument, one side of an
    arithmetic expression compared against a column — still fails closed.
    """
    return isinstance(placeholder.parent, (exp.Limit, exp.Offset))


def resolve_placeholder_classes(
    tree: exp.Expr, snapshot: SchemaSnapshot
) -> dict[str, DataClass]:
    """Map each named ``$placeholder`` to the class of the column it filters.

    A parameter is the same question :func:`resolve_output_classes` asks of a
    projection, asked of an input, so it fails closed the same way: anything
    that does not resolve to exactly one classified column is
    ``FAIL_CLOSED_CLASS``. One placeholder used in two places with *different*
    classes also fails closed — it identifies neither.

    Consumers render a LOW-classed binding as a literal, so under-classifying
    here prints a value in the clear beside the rows it selected.

    One position is exempt rather than fail-closed — see
    :func:`_is_row_count_position`.
    """
    alias_map = _build_alias_map(tree)
    # A placeholder can sit in any scope, so this path needs one map for the
    # whole tree — which is last-write-wins. An alias two tables bind therefore
    # fails closed rather than resolving against whichever table came last; see
    # :func:`_ambiguous_aliases`.
    ambiguous = _ambiguous_aliases(tree)
    shadowed = _scope_source_names(tree)
    found: dict[str, DataClass] = {}
    for placeholder in tree.find_all(*PLACEHOLDER_NODES):
        name = placeholder_name(placeholder)
        if not name:
            continue
        column = _compared_column(placeholder)
        key = (
            None
            if column is None or column.table in ambiguous
            else _column_key(column, alias_map, snapshot, shadowed)
        )
        if key is None and _is_row_count_position(placeholder):
            resolved = DataClass.AGGREGATE
        else:
            resolved = (
                FAIL_CLOSED_CLASS
                if key is None
                else (_class_of_key(key) or FAIL_CLOSED_CLASS)
            )
        prior = found.get(name)
        found[name] = (
            resolved if prior is None or prior is resolved else FAIL_CLOSED_CLASS
        )
    return found


@dataclass(frozen=True, slots=True)
class ProjectionSource:
    """Where one output column came from, as far as the query text can say.

    ``passthrough`` is a fact about the projection: it is a bare column
    reference, not an expression. ``upstream`` is a fact about the *catalog*:
    the ``schema.table.column`` this database can confirm it names. The two are
    separate because a passthrough column over a view that has not been built
    yet is resolvable in principle and unconfirmable in practice, and reporting
    that as "computed" would be a lie about the query.
    """

    passthrough: bool
    upstream: str | None


def resolve_projection_sources(
    tree: exp.Expr, snapshot: SchemaSnapshot
) -> dict[str, ProjectionSource]:
    """Map each output column name to the upstream column it passes through.

    The provenance half of :func:`resolve_output_classes`, which answers the
    same question about *class*. Keyed identically — output names from the first
    branch, insertion-ordered, unnamed projections suffixed by position — so a
    caller can join the two.

    Branches are merged **by position**, exactly as classes are, because that is
    what SQL does: output column *i* receives rows from branch *i* of every
    branch. Merging by alias instead invents one output column per branch alias
    and hands the first branch's table back as the sole upstream of a column
    every branch feeds.

    A ``UNION`` whose branches disagree on a column's source names no single
    upstream for it, the same collapse :func:`_combined_class` performs on
    class. The two fields collapse independently: two branches that both pass a
    column through are still a passthrough even when the columns differ, while
    one branch passing through and another aggregating is not.
    """
    try:
        qualified = _qualified(tree, snapshot)
    except SqlSchemaError:
        # A report over a view that has not been built yet cannot be qualified.
        # Its projections are still readable as passthrough-or-computed, which is
        # strictly more than nothing. Only a table written schema-qualified still
        # resolves an upstream here; the rest carry no schema for the alias map to
        # key on, so they name none.
        qualified = tree
    alias_map = _build_alias_map(qualified)
    # Merging is positional across branches, so one tree-wide map is what this
    # path needs — and an alias two branches bind to different tables would name
    # an upstream the value never came from. Withhold it instead.
    ambiguous = _ambiguous_aliases(qualified)
    shadowed = _scope_source_names(qualified)

    branches = _union_select_branches(qualified) or [qualified]
    per_branch = [
        [
            _projection_source(projection, alias_map, snapshot, shadowed, ambiguous)
            for projection in select.expressions
        ]
        for select in branches
    ]
    sources: dict[str, ProjectionSource] = {}
    for position, projection in enumerate(branches[0].expressions):
        # Same key scheme as `resolve_output_classes`: an unaliased expression
        # yields "" from `alias_or_name`, and a positional suffix keeps two of
        # them distinct so the second cannot overwrite the first.
        name = projection.alias_or_name or f"?_{position}"
        candidates = [
            branch[position] for branch in per_branch if position < len(branch)
        ]
        sources[name] = _combined_source(candidates)
    return sources


def _projection_source(
    projection: exp.Expr,
    alias_map: dict[str, tuple[str, str]],
    snapshot: SchemaSnapshot,
    shadowed: frozenset[str],
    ambiguous: frozenset[str] = frozenset(),
) -> ProjectionSource:
    """Read one projection's passthrough-and-upstream facts."""
    inner = projection.unalias()
    if not isinstance(inner, exp.Column):
        return ProjectionSource(passthrough=False, upstream=None)
    if inner.table in ambiguous:
        # Still a passthrough — that is a fact about the projection text — but no
        # upstream this map can name honestly.
        return ProjectionSource(passthrough=True, upstream=None)
    key = _column_key(inner, alias_map, snapshot, shadowed)
    return ProjectionSource(
        passthrough=True, upstream=None if key is None else ".".join(key)
    )


def _combined_source(candidates: Sequence[ProjectionSource]) -> ProjectionSource:
    """Collapse one output position's sources across every branch feeding it."""
    if not candidates:  # pragma: no cover — branches[0] always supplies one
        return ProjectionSource(passthrough=False, upstream=None)
    upstreams = {candidate.upstream for candidate in candidates}
    return ProjectionSource(
        passthrough=all(candidate.passthrough for candidate in candidates),
        upstream=next(iter(upstreams)) if len(upstreams) == 1 else None,
    )


def read_column_classes(
    tree: exp.Expr, snapshot: SchemaSnapshot
) -> tuple[tuple[str, str, str, str], ...]:
    """Sorted ``(schema, table, column, class)`` for every column ``tree`` reads.

    Table-scoped rather than projection-scoped, because this is the input set a
    *stored* class map goes stale against: reclassifying any column of a table
    the query reads can change what the next derivation returns, not only the
    columns the query names today. Undeclared columns contribute
    ``FAIL_CLOSED_CLASS`` — the answer ``_scope_input_max`` already gives them —
    so a registry gap moves the key instead of dropping out of it.

    Callers must pass the **unqualified** parsed tree, the same one on both the
    save and run paths: ``qualify`` can rewrite table references, and two
    differently-prepared trees would produce two keys for one query and leave
    every run on the mismatch branch.
    """
    tables = _tables_in_scope(tree, snapshot)
    read: list[tuple[str, str, str, str]] = []
    for key in snapshot.columns:
        schema, table, column = key
        if (schema, table) in tables:
            read.append((
                schema,
                table,
                column,
                (_class_of_key(key) or FAIL_CLOSED_CLASS).value,
            ))
    return tuple(sorted(read))


# Constructs that read columns without naming them, so no column walk can bound them.
_UNNAMED_READS = (
    exp.Columns,
    exp.Pivot,
    exp.PositionalColumn,
    exp.Summarize,
)


def _reads_unnamed_columns(tree: exp.Expr) -> bool:
    if any(tree.find_all(*_UNNAMED_READS)):
        return True
    if any(
        join.args.get("method") in ("NATURAL", "POSITIONAL")
        for join in tree.find_all(exp.Join)
    ):
        return True
    if any(
        not isinstance(table.this, exp.Identifier) or _renames_columns(table)
        for table in tree.find_all(exp.Table)
    ):
        return True
    # COUNT(*) counts rows; any other star left after expansion is unresolved.
    return any(
        not isinstance(star.parent, exp.Count)
        or any(value for value in star.args.values())
        for star in tree.find_all(exp.Star)
    )


def input_tier(tree: exp.Expr, expanded: exp.Expr, snapshot: SchemaSnapshot) -> Tier:
    """The highest tier among every column a query reads, filters included.

    For deciding whether a caller may ask the question at all, so it errs high:
    a name resolves to every same-named column of every table in the query, and
    anything that resolves to none is CRITICAL. ``tree`` is the query as written
    and ``expanded`` its ``expand_star`` form; ``qualify`` drops ``NATURAL`` and
    ``USING``, and only it names the columns behind ``*``.
    """
    # Star expansion is what `expanded` is for, so only its leftovers count.
    written = tree.copy()
    for star in list(written.find_all(exp.Star)):
        projection = star.parent if isinstance(star.parent, exp.Column) else star
        if isinstance(projection.parent, exp.Select):
            projection.replace(exp.Literal.number(1))
    if _reads_unnamed_columns(written) or _reads_unnamed_columns(expanded):
        return Tier.CRITICAL

    columns: dict[str, list[tuple[str, str, str]]] = {}
    tables = _tables_in_scope(tree, snapshot)
    for key in snapshot.columns:
        if key[:2] in tables:
            columns.setdefault(key[2].lower(), []).append(key)
    binders = {
        name.lower()
        for table in tree.find_all(exp.Table)
        for name in (table.name, table.alias)
        if name
    }
    # Names the query itself defines. Whatever they were built from is walked too.
    derived_binders = {
        node.alias_or_name.lower()
        for source in (tree, expanded)
        for node in source.find_all(exp.DerivedTable)
    }
    derived = {alias.alias.lower() for alias in tree.find_all(exp.Alias)} | {
        column.name.lower()
        for alias in tree.find_all(exp.TableAlias)
        for column in alias.columns
    }

    names: set[str] = set()
    qualifiers: set[str] = set()
    for column in (*written.find_all(exp.Column), *expanded.find_all(exp.Column)):
        names.add(column.name.lower())
        if column.table:
            qualifiers.add(column.table.lower())
    for join in tree.find_all(exp.Join):
        names.update(item.name.lower() for item in join.args.get("using") or ())

    # `t` alone is the whole row, and `x.y` may be a field of a column named `x`.
    if names & binders or qualifiers - binders - derived_binders:
        return Tier.CRITICAL
    if names - columns.keys() - derived - derived_binders:
        return Tier.CRITICAL
    read = {key for name in names | qualifiers for key in columns.get(name, ())}
    return max((_input_column_tier(key) for key in read), default=Tier.LOW)


def _input_column_tier(key: tuple[str, str, str]) -> Tier:
    """A column's tier as a question's subject; undeclared raw/prep counts High."""
    schema, table, column = key
    if schema in _INTERNAL_SCHEMAS:
        declared = INTERNAL_CRITICAL.get((schema, table), {}).get(column)
        return declared.tier if declared is not None else Tier.HIGH
    data_class = _class_of_key(key)
    return data_class.tier if data_class is not None else Tier.CRITICAL


def derive_query_tier(output_classes: dict[str, DataClass]) -> Tier:
    """Max tier across all output columns; LOW for an empty projection."""
    if not output_classes:
        return Tier.LOW
    return max(c.tier for c in output_classes.values())


# ---------------------------------------------------------------------------
# Reports declared-class lookup
# ---------------------------------------------------------------------------


@functools.cache
def reports_class_map() -> dict[tuple[str, str], dict[str, DataClass]]:
    """(schema, table) -> {column: DataClass}, merged from two sources.

    Reports declare their classes on @report(classes=...) (ADR-013); lineage
    can't derive them because SQLMesh deploys reports.* as `SELECT *` pointers.
    A deployed reports.* view without an @report runner yet (net_worth) is
    covered by the generated module in reports/definitions/_derived_classes.py
    instead — see that module's docstring and
    scripts/generate_derived_report_classes.py. Both sources are imported
    lazily to avoid a privacy<->reports import cycle and to keep the CLI
    cold-start path from eagerly loading report runners.

    The generator excludes every runner-backed view by construction (it reads
    ALL_REPORTS to build the exclusion set), so a key present in both sources
    is impossible rather than merely detected — unlike the hand-written bridge
    this module replaced, there is no duplicate-guard to maintain here.

    Coverage (package reports): this maps only the in-tree ``ALL_REPORTS``
    runners plus the generated module. The framework also ships
    ``discover_reports()`` (``reports/_framework/registry.py``) for
    package-contributed ``@report`` runners, but that scanner is NOT wired
    into the live server yet, so no ``reports.*`` view outside
    ``ALL_REPORTS``/the generated module can be deployed today. When
    package-report discovery IS wired in (M2M), it MUST feed this map too —
    otherwise a package report with an undeclared CRITICAL column resolves to
    the unmasked ``AGGREGATE`` fallback, reopening the masking hole this
    module closes.
    Backstop: ``test_reports_classification.py`` fails if any *deployed*
    ``reports.*`` view is uncovered here.
    """
    from moneybin.reports._framework.registry import spec_of
    from moneybin.reports.definitions import ALL_REPORTS
    from moneybin.reports.definitions._derived_classes import (
        DERIVED_REPORT_CLASSES,
    )

    out: dict[tuple[str, str], dict[str, DataClass]] = {}
    for runner in ALL_REPORTS:
        spec = spec_of(runner)
        # A dynamic report is not graph-backed, so it has no (schema, table) to
        # key on. Its classes live in app.user_reports and reach redaction
        # through its synthesized spec, never through this view-keyed map.
        if spec.view is None:
            continue
        out[(spec.view.schema, spec.view.name)] = dict(spec.classes)
    for key, cols in DERIVED_REPORT_CLASSES.items():
        out[key] = dict(cols)
    return out
