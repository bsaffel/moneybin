"""sqlglot column lineage: what a query reads, and what its columns hold.

Hiding account numbers does not depend on tracing. Caller-written SQL runs
against masked views (``masked_views``), so this module only answers:

* which catalog columns a query reads (``input_columns``, ``tables_in_scope``),
  for the views, the consent gates, and the envelope's sensitivity;
* which class each output column carries (``resolve_output_classes``), for the CI
  check that a packaged report's declared classes match its SQL, and for
  formatting a query's columns in a terminal.

Classes come from the ``CLASSIFICATION`` registry for ``core`` and ``app``, each
column's declared class on ``@report`` for ``reports`` (SQLMesh deploys
those views as ``SELECT *`` pointers lineage cannot classify, ADR-013), and the
short ``INTERNAL_CRITICAL`` declaration for ``raw`` and ``prep``, where every
other column is ``DataClass.INTERNAL``: those schemas grow with each import
format and mint views from a user's own headers, so no completeness test is
possible there. Callers restrict a query to these five schemas first.

A projection that cannot be traced is ``UNRESOLVED``, never a guess.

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
import re
from collections.abc import Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
from typing import cast

import duckdb
import sqlglot
from sqlglot import MappingSchema, exp
from sqlglot.errors import OptimizeError, ParseError
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, build_scope

from moneybin.database import Database
from moneybin.privacy.redaction import mask_strength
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


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------


class SqlParseError(Exception):
    """SQL did not parse under the DuckDB dialect."""


class SqlSchemaError(Exception):
    """Query references a table/column absent from the schema snapshot."""


class UnresolvedProjectionError(Exception):
    """A projection could not be traced under ``strict=True``."""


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
    finding what a query reads. ``mapping`` drives sqlglot star expansion and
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
    A schema admitted by the gate but missing here gets no masked views, so
    every query over it fails to bind.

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
    for.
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
    (``resolve_projection_sources``) have only this set.

    Deliberately whole-query rather than per-scope: a name bound anywhere is at
    worst declined here and reported as untraced, while a too-narrow set names
    the wrong column.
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
    shadowed: frozenset[str],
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
    this only through ``_catalog_key``.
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


# ---------------------------------------------------------------------------
# Output-class resolution + aggregation tier rules
# ---------------------------------------------------------------------------


# The schemas where an undeclared column is readable, not a declaration gap.
_INTERNAL_SCHEMAS = frozenset({"raw", "prep"})


def column_class(key: tuple[str, str, str]) -> DataClass | None:
    """The declared class of one catalog column; None when it has none."""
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
    # HERE so every caller, the masked views included, gives one answer.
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


def tables_in_scope(tree: exp.Expr, snapshot: SchemaSnapshot) -> set[tuple[str, str]]:
    """Every classified ``(schema, table)`` ``tree`` reads from, however it reads it.

    Resolution mirrors ``tables_outside_schemas``: schema-qualified tables are
    taken directly, bare names are resolved against the snapshot (and a name
    matching in two schemas contributes both).

    CTE names are deliberately not filtered out: one named after a catalog table
    counts that table as read, which errs toward asking for more consent.

    Identifiers are matched case-insensitively and returned in the *snapshot's*
    casing, for the reason ``tables_outside_schemas`` case-folds: DuckDB resolves
    identifiers without regard to case, and callers pass the tree exactly as the
    user wrote it. Comparing raw casing against the snapshot returned an empty
    set for ``FROM CORE.DIM_ACCOUNTS`` — a table every gate had already admitted
    — which left the masked views without that table. Returning the snapshot's own casing is what lets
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
    return any(is_pdf_seed_table(*key) for key in tables_in_scope(tree, snapshot))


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


def _within_counting_agg(node: exp.Expr, stop: exp.Expr) -> bool:
    """True if ``node`` sits inside a counting aggregate at or below ``stop``.

    A column inside ``COUNT(...)`` / ``COUNT(DISTINCT ...)``, or in its ``FILTER
    (WHERE …)``, is collapsed to a count — its value never surfaces. Unlike ``_within_subquery`` this checks
    ``stop`` itself, so a projection that *is* the count (``COUNT(account_id)``)
    is handled correctly.
    """
    parent = node.parent
    while parent is not None:
        counted = parent.this if isinstance(parent, exp.Filter) else parent
        if isinstance(counted, _COUNTING_AGGS):
            return True
        if parent is stop:
            break
        parent = parent.parent
    return False


# Depth bound for CTE / derived-table recursion. The deepest reports model
# (recurring_subscriptions) chains three levels; 16 leaves ample headroom while
# guaranteeing termination on a pathological nesting.
#
# Exhausting it leaves the column untraced.
_MAX_SCOPE_DEPTH = 16


@dataclass(frozen=True)
class _ResolveCtx:
    """Per-call resolution state threaded through nested-scope recursion.

    ``seen`` holds ``id()`` of the scopes already entered on this path, which is
    what makes a self-referencing (``WITH RECURSIVE``) CTE terminate instead of
    looping. Every scope is kept alive by the root scope for the duration of the
    call, so the ids cannot be recycled underneath us.

    ``strict`` turns an untraceable projection into an error.

    ``shadowed`` is every qualifier in ``tree`` that must not resolve against
    the catalog (see ``_scope_source_names``). Computed once per call and
    carried unchanged through the recursion; ``_catalog_key`` consults it only
    where no scope binds the qualifier.

    """

    snapshot: SchemaSnapshot
    sql_for_log: str
    depth: int
    seen: frozenset[int]
    strict: bool
    shadowed: frozenset[str]
    # Finished typed-text answers, so a column read many times resolves once.
    typed_memo: dict[tuple[object, ...], tuple[bool, bool]] | None = field(
        default=None, compare=False
    )


def _output_indexes(source: Scope, name: str) -> list[int]:
    """Every position of output column ``name`` within nested scope ``source``.

    A name can sit at several: ``*`` over a ``NATURAL`` or ``SEMI`` join expands
    to both sides' ``x`` where DuckDB returns one, so the caller must combine
    them rather than let either side answer alone.

    Resolution is positional rather than by-name because a set operation takes
    its output NAMES from the first branch while drawing VALUES from every
    branch. Matching later branches by name would miss the branch that supplies
    a CRITICAL value under a different local alias, and under-redact.

    Unwraps ``exp.Union`` only — deliberately narrower than
    ``_union_select_branches``, which must handle ``exp.SetOperation`` because
    nothing above it can supply a fallback. Here an ``EXCEPT`` / ``INTERSECT``
    scope falls out of the loop as a non-Select and returns nothing, which the
    caller reports as untraced. That is safe, so widening this to ``SetOperation``
    would only trade over-redaction for precision — not a correctness fix, and
    it is not made here. Do NOT widen it without re-checking that
    ``_class_at_index`` still refuses to average away the right operand.
    """
    select = source.expression
    while isinstance(select, exp.Union):
        select = select.left
    if not isinstance(select, exp.Select):
        return []
    return [i for i, p in enumerate(select.selects) if p.alias_or_name == name]


def _class_at_index(source: Scope, index: int, ctx: _ResolveCtx) -> DataClass | None:
    """Class of nested scope ``source``'s output column at ``index``.

    Returns None when the position cannot be resolved (depth exhausted, cycle,
    unexpanded star, or a shape we don't model) so nothing invents an answer.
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
        # outright leaves the position untraced, which is the rule the top-level union path in resolve_output_classes already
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
        or is untraced — never from a same-named catalog
        table.**

    This is ordinary SQL semantics before it is a security rule: a CTE shadows a
    same-named base table, so resolving ``dim_accounts.account_type`` against
    ``core.dim_accounts`` is simply the wrong answer. It is *also* a leak, and
    was the one this split closes: when resolution inside the scope declined
    (depth exhausted), control used to fall through to ``_column_key``, which
    resolved the CTE name to a catalog row and returned that permissive class as
    a confident answer — so the decline was lost.
    Same root cause as the depth-exhaustion leak, through a different door.
    Returning the Scope here lets the caller distinguish "not a scope source"
    (fall through to the catalog) from "scope source we could not resolve"
    (decline).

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
        # decline rather than guess.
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


# What a literal parses to, sign and type included (``-7``, ``DATE '2026-01-01'``).
# An allow-list, so a column, subquery, function or placeholder is never literal.
_LITERAL_NODES: tuple[type[exp.Expr], ...] = (
    exp.Literal,
    exp.Boolean,
    exp.Null,
    exp.Neg,
    exp.Paren,
    exp.Cast,
    exp.DataType,
    exp.DataTypeParam,
)


def _reads_literal_values(col: exp.Column, scope: Scope | None) -> bool:
    """True if ``col`` reads a ``VALUES`` position that is a literal in every row.

    Such a column holds only what the query's author typed. Without this it took
    the class of whatever table shared the ``FROM``.
    The source is found through ``_binding_scope``, never by name, and any doubt
    (a pivot, a repeated or missing column name) leaves it untraced: a row
    may hold ``a.routing_number``, one position from a literal.
    """
    binding = _binding_scope(col, scope) if scope is not None else None
    if binding is None:
        return False
    node = binding.selected_sources[col.table][0]
    if not isinstance(node, exp.Values) or node.args.get("pivots"):
        return False
    names = [name.lower() for name in node.alias_column_names]
    if names.count(col.name.lower()) != 1:
        return False
    index = names.index(col.name.lower())
    return all(
        isinstance(row, exp.Tuple)
        and len(row.expressions) == len(names)
        and all(isinstance(n, _LITERAL_NODES) for n in row.expressions[index].walk())
        for row in node.expressions
    )


def _class_in_source_scope(
    col: exp.Column, source: Scope, ctx: _ResolveCtx
) -> DataClass | None:
    """Class of ``col`` as produced by the CTE / derived-table scope it reads from.

    None means "this scope could not answer" — never "look somewhere else". See
    ``_source_scope_of`` for the invariant that makes the difference load-bearing.
    """
    found: list[DataClass] = []
    for index in _output_indexes(source, col.name):
        dc = _class_at_index(source, index, ctx)
        if dc is None:
            return None
        found.append(dc)
    return _combined_class(found) if found else None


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


def _resolve_projection(
    proj: exp.Expr,
    scope: Scope | None,
    ctx: _ResolveCtx,
    alias_map: dict[str, tuple[str, str]],
) -> DataClass | None:
    """Class of ``proj``, or None when any part of it cannot be resolved.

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
    # below; it declines here.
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

    # Built only when the projection actually nests a SELECT (a scalar or IN
    # subquery); the common case pays nothing.
    subscopes: dict[int, Scope] = (
        _subquery_scopes_by_select(scope)
        if scope is not None and inner.find(exp.Select) is not None
        else {}
    )

    cols = list(inner.find_all(exp.Column))

    # A counting aggregate at the projection's TOP level collapses values to a
    # count — but it only governs the projection when EVERY column reference is
    # itself inside a counting aggregate (e.g. COUNT(DISTINCT account_id) → LOW).
    # A column that surfaces ALONGSIDE the count (COUNT(*) + account_id) returns
    # its value directly, so the count must NOT suppress it; fall through to
    # classify by that column. A count inside a scalar subquery
    # (`(SELECT COUNT(*) FROM t) + amount`) never governs — its tier still comes
    # from the co-referenced columns (here, `amount`).
    if any(
        isinstance(n, _COUNTING_AGGS) and not _within_subquery(n, inner)
        for n in inner.find_all(exp.AggFunc)
    ) and not any(not _within_counting_agg(c, inner) for c in cols):
        return DataClass.AGGREGATE

    if not cols:
        # Only literals, bound parameters and counted rows are left: an opaque
        # node was declined above, by `_has_uncounted_opaque`.
        return DataClass.AGGREGATE

    classes: list[DataClass] = []
    for col in cols:
        col_scope = _scope_of_column(col, inner, scope, subscopes)
        if _reads_literal_values(col, col_scope):
            classes.append(DataClass.AGGREGATE)  # as a projected literal is
            continue
        source_scope = _source_scope_of(col, col_scope)
        if source_scope is not None:
            # INVARIANT: a CTE / derived-table column resolves INSIDE that
            # source or not at all — never against the catalog. Declining here
            # (rather than falling through to _column_key) is the whole point:
            # the catalog holds a same-named table whose class is unrelated, and
            # answering from it converts this decline into a confident, wrong,
            # usually more permissive class.
            dc_scope = _class_in_source_scope(col, source_scope, ctx)
            if dc_scope is None:
                return None
            classes.append(dc_scope)
            continue
        key = _catalog_key(col, col_scope, alias_map, snapshot, ctx.shadowed)
        if key is None:
            return None
        dc = column_class(key)
        if dc is None:
            return _coverage_gap_class(key, sql_for_log)
        classes.append(dc)

    # Value-preserving agg or plain expression: highest-tier referenced class —
    # via `_combined_class`, because the projected value is derived from ALL of
    # these columns, and two different CRITICAL classes cannot stand in for each
    # other (`last_four || routing_number` must not take the partial mask).
    return _combined_class(classes)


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
            "from source; strict mode refuses to call it unresolved"
        )
    return FAIL_CLOSED_CLASS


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
    classifier then degrades to alias-map-only resolution rather than failing
    the query.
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
) -> dict[str, DataClass]:
    """Map each output column name (insertion-ordered) to its DataClass.

    Output names come from the first branch (SQL semantics). For set operations
    each output position is classified across ALL branches and combined by max
    tier, so a CRITICAL column in any branch masks that position.

    A projection that cannot be traced is ``UNRESOLVED``, or an
    ``UnresolvedProjectionError`` under ``strict``: the build-time report-class
    deriver's map is a verified artifact, while a query's classes only choose how
    its columns print.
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
        strict=strict,
        shadowed=_scope_source_names(tree),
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
        dc = _combined_class(candidates) if candidates else DataClass.AGGREGATE
        # A repeated name combines too. `*` over a NATURAL or SEMI join expands to
        # both sides' `x` where DuckDB returns one, so letting the last one answer
        # published a routing number under a joined literal's class.
        out[name] = _combined_class([out[name], dc]) if name in out else dc
    return out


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
    schema gate can resolve every table it names.** ``exp.Describe`` holds a
    real ``exp.Table``; ``exp.Show`` names no table at all, so there is nothing
    to resolve.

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
    return isinstance(tree, (exp.Describe, exp.Show))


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


# `$name` parses to TWO different node types depending on whether SQLMesh has
# been imported into the process. Bare sqlglot yields `Placeholder(this="name")`;
# SQLMesh's dialect extensions rewrite the tokenizer so the same text yields
# `Parameter(this=Var(this="name"))` — its macro-parameter syntax. MoneyBin
# imports SQLMesh on several paths (transform, doctor, `sqlmesh_context`), so
# which shape a given process sees depends on import order, and matching only one
# would find no parameters at all in half the processes.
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


# Arithmetic and comparison return a result their operands only fed:
# ``100.0 * n / total``, ``COUNT(*) >= 1000``.
_ARITHMETIC_NODES: tuple[type[exp.Expr], ...] = (
    exp.Predicate,
    exp.Add,
    exp.Sub,
    exp.Mul,
    exp.Div,
    exp.IntDiv,
    exp.Mod,
    exp.Pow,
)

# Fewer digits than this cannot be an account number: `written_label`'s bound.
_IDENTIFIER_DIGITS = 4


def _under(node: exp.Expr, inner: exp.Expr, kinds: tuple[type[exp.Expr], ...]) -> bool:
    """True if a node of one of ``kinds``, at or below ``inner``, holds ``node``."""
    parent = node.parent
    while parent is not None:
        if isinstance(parent, kinds):
            return True
        if parent is inner:
            break
        parent = parent.parent
    return False


def _under_arithmetic(node: exp.Expr, inner: exp.Expr) -> bool:
    """True if arithmetic or a comparison within ``inner`` consumes ``node``."""
    return _under(node, inner, _ARITHMETIC_NODES)


def _under_predicate(node: exp.Expr, inner: exp.Expr) -> bool:
    """True if a test within ``inner`` consumes ``node`` and answers yes or no.

    Arithmetic is not enough for text or a parameter: ``$acct + 0`` returns it.
    """
    return _under(node, inner, (exp.Predicate,))


def _is_typed_number(literal: exp.Literal, inner: exp.Expr) -> bool:
    """True if ``literal`` is a whole number long enough to identify, returned whole.

    Judged by value, so ``1234.0`` and ``1e12`` count and ``1000.5`` does not.
    """
    try:
        value = Decimal(literal.name)
    except InvalidOperation:
        return False
    if not value.is_finite() or value != value.to_integral_value():
        return False
    return len(str(abs(int(value)))) >= _IDENTIFIER_DIGITS and not _under_arithmetic(
        literal, inner
    )


def _is_count(node: exp.Expr) -> bool:
    """True for a count, with or without the filter or window that scopes it."""
    while isinstance(node, (exp.Window, exp.Filter, exp.IgnoreNulls, exp.RespectNulls)):
        node = node.this
    return isinstance(node, _COUNTING_AGGS)


def _value_nodes(inner: exp.Expr) -> list[exp.Expr]:
    """The nodes of ``inner`` whose value can reach its result.

    Skips what a count collapses, its filter and window included, and everything
    in a nested query but its own projections: a filter there is not an output.
    """
    found: list[exp.Expr] = []
    stack = [inner]
    while stack:
        node = stack.pop()
        if _is_count(node):
            continue
        found.append(node)
        if isinstance(node, exp.SetOperation):
            # Its branches each fill the value: the caller merges them as such.
            continue
        if isinstance(node, exp.Select):
            stack.extend(node.selects)
        elif isinstance(node, (exp.Replace, exp.RegexpReplace)):
            # The pattern finds what to change; the text and its replacement
            # come back.
            stack.append(node.this)
            if node.args.get("replacement") is not None:
                stack.append(cast(exp.Expr, node.args["replacement"]))
        elif isinstance(node, exp.Pad):
            # The width cuts or fills; the text and its padding come back.
            stack.append(node.this)
            if node.args.get("fill_pattern") is not None:
                stack.append(cast(exp.Expr, node.args["fill_pattern"]))
        elif (
            isinstance(node, exp.ConcatWs)
            and len(node.expressions) == 2
            and not isinstance(
                node.expressions[1].unnest(), (exp.Columns, exp.Star, exp.Null)
            )
        ):
            # One value takes no separator, so the separator never comes back.
            # A COLUMNS or star can expand to several, and NULL stands for one.
            stack.append(node.expressions[1])
        elif isinstance(node, (exp.Translate, exp.Overlay)):
            # The characters to find and the position to place at choose what
            # changes; the text and what replaces it come back.
            stack.append(node.this)
            key = "to" if isinstance(node, exp.Translate) else "expression"
            if node.args.get(key) is not None:
                stack.append(cast(exp.Expr, node.args[key]))
        elif isinstance(node, (exp.Lead, exp.Lag)):
            # The offset picks a row; the value and the default come back.
            stack.append(node.this)
            if node.args.get("default") is not None:
                stack.append(cast(exp.Expr, node.args["default"]))
        elif isinstance(
            node,
            (
                exp.ArgMax,
                exp.ArgMin,
                exp.Nullif,
                exp.NthValue,
                exp.Substring,
                exp.Left,
                exp.Right,
                exp.Repeat,
                exp.Split,
                exp.RegexpSplit,
                exp.SplitPart,
                exp.RegexpExtract,
                exp.RegexpExtractAll,
                exp.Trim,
            ),
        ):
            # The later arguments rank, test, count or cut; the first comes back.
            stack.append(node.this)
        elif (arguments := _says_nothing(node)) is not None:
            stack.extend(arguments)
        elif isinstance(node, (exp.Window, exp.Filter, exp.Order)):
            # The partition, order and filter choose rows; only the function's
            # own argument is returned. WITHIN GROUP is walked whole: there the
            # ordered value is the one returned, and its ORDER has no argument.
            if node.this is not None:
                stack.append(node.this)
            else:
                stack.extend(node.iter_expressions())
        elif isinstance(node, exp.Case):
            # The conditions choose a branch; only a branch's result is returned.
            for branch in cast(list[exp.Expr], node.args.get("ifs") or []):
                stack.append(cast(exp.Expr, branch.args["true"]))
            if node.args.get("default") is not None:
                stack.append(cast(exp.Expr, node.args["default"]))
        elif isinstance(node, exp.If):
            for key in ("true", "false"):
                if node.args.get(key) is not None:
                    stack.append(cast(exp.Expr, node.args[key]))
        else:
            stack.extend(node.iter_expressions())
    return found


def _states_typed_text(inner: exp.Expr, *, numbers: bool = True) -> bool:
    """True if ``inner`` can return text the author or the caller typed.

    A parameter and a quoted literal always can, except a literal date or time
    (``DATE '2026-01-01'``), which can hold no identifier, and either one a test
    consumes (``$acct IS NOT NULL``). A number can when it is a whole number of
    four digits or more and no arithmetic or test consumes it; ``numbers=False``
    says arithmetic outside ``inner`` already does.
    """
    for node in _value_nodes(inner):
        if isinstance(node, (exp.Parameter, exp.Placeholder)):
            if not _under_predicate(node, inner):
                return True
            continue
        if not isinstance(node, exp.Literal):
            continue
        if not node.is_string:
            if numbers and _is_typed_number(node, inner):
                return True
            continue
        if _under_predicate(node, inner):
            continue
        parent = node.parent
        if not (
            isinstance(parent, exp.Cast)
            and parent.to.is_type(*exp.DataType.TEMPORAL_TYPES)
        ):
            return True
    return False


def _values_names(node: exp.Values) -> list[str] | None:
    """Lower-cased column names of a ``VALUES`` list, or None if it is malformed."""
    rows = node.expressions
    if not rows or not all(isinstance(row, exp.Tuple) for row in rows):
        return None
    # DuckDB names what the alias list leaves out `col0`, `col1`, and so on.
    names = [name.lower() for name in node.alias_column_names]
    width = len(rows[0].expressions)
    return names + [f"col{position}" for position in range(len(names), width)]


def _values_typed_and_stored(
    node: exp.Values,
    index: int,
    scope: Scope | None,
    ctx: _ResolveCtx,
    *,
    numbers: bool = True,
) -> tuple[bool, bool]:
    """:func:`_typed_and_stored` for position ``index`` of a ``VALUES`` list.

    Rows merge as UNION branches do: one row of typed text is enough to put it
    in the column. A row of the wrong width counts as one, since nothing says
    what it holds. Each cell is read as a projection is, in ``scope``.
    """
    return _merged([
        _typed_and_stored(row.expressions[index], scope, ctx, numbers=numbers)
        if isinstance(row, exp.Tuple) and index < len(row.expressions)
        else (True, False)
        for row in node.expressions
    ])


def _list_item(
    item: exp.Expr, scope: Scope, ctx: _ResolveCtx, *, numbers: bool
) -> tuple[bool, bool]:
    """:func:`_typed_and_stored` for one ``UNNEST`` argument, element by element.

    Each element of a written list becomes its own row, so they merge as rows
    do. Anything else that builds a list is read whole, and typed text anywhere
    in it wins: nothing here says which element a row gets.
    """
    while isinstance(item, (exp.Paren, exp.Cast)):
        item = item.this
    if isinstance(item, exp.Array):
        return _merged([
            _list_item(element, scope, ctx, numbers=numbers)
            for element in item.expressions
        ])
    typed, stored = _typed_and_stored(item, scope, ctx, numbers=numbers)
    return typed, stored and not typed


def _reads_values(
    col: exp.Column, scope: Scope | None, ctx: _ResolveCtx, *, numbers: bool = True
) -> tuple[bool, bool] | None:
    """The answer for ``col`` when it reads a ``VALUES`` list, else None.

    Wider than :func:`_reads_literal_values`, which a parameter fails:
    ``VALUES ($acct)`` is typed text all the same, in any one row.
    """
    binding = _binding_scope(col, scope) if scope is not None else None
    if binding is None:
        return None
    node = binding.selected_sources[col.table][0]
    if isinstance(node, exp.Unnest):
        if ctx.depth <= 0:
            return True, False
        # A list written in the query is typed text spread over rows.
        inner_ctx = replace(ctx, depth=ctx.depth - 1)
        return _merged([
            _list_item(item, binding, inner_ctx, numbers=numbers)
            for item in node.expressions
        ])
    if not isinstance(node, exp.Values) or node.args.get("pivots"):
        return None
    names = _values_names(node)
    if names is None or names.count(col.name.lower()) != 1:
        return None
    if ctx.depth <= 0:
        # Too deep to read, and nothing says the list holds stored values.
        return True, False
    # The binding scope, not the VALUES one: sqlglot hangs a cell's scalar
    # subquery off the SELECT that reads the list.
    return _values_typed_and_stored(
        node,
        names.index(col.name.lower()),
        binding,
        replace(ctx, depth=ctx.depth - 1),
        numbers=numbers,
    )


def _reads_generated_source(col: exp.Column, scope: Scope | None) -> bool:
    """True if ``col`` reads a source that is not a table and cannot be followed.

    :func:`_source_scope_of` declines a pivot and an alias that renames columns.
    Over a table that still means stored data; over a derived table it does not.
    """
    if scope is None:
        return False
    if col.table:
        binding = _binding_scope(col, scope)
        if binding is None:
            # A pivot's alias names the pivoted source, which the scope keeps
            # under the source's own alias.
            walk: Scope | None = scope
            while walk is not None:
                for node, _ in walk.selected_sources.values():
                    if any(
                        pivot.alias == col.table
                        for pivot in cast(list[exp.Expr], node.args.get("pivots") or [])
                    ):
                        return True
                walk = walk.parent
            return False
        node, source = binding.selected_sources[col.table]
    elif len(scope.selected_sources) == 1:
        node, source = next(iter(scope.selected_sources.values()))
    else:
        return False
    # A pivot or unpivot makes columns, labels among them, even over a table.
    return (
        isinstance(source, Scope)
        or not isinstance(node, exp.Table)
        or bool(node.args.get("pivots"))
    )


_FORMAT_FUNCTIONS = ("printf", "format")
# The field shapes known to print their whole argument. Anything else, such as
# a zero or dynamic precision, may print none of it.
_FORMAT_FIELD = re.compile(r"\{\d*(:,?(\.\d+f)?)?\}")
_PRINTF_CONVERSION = re.compile(r"%(\d+\$)?(s|d|\.\d+f)")


def _beside_fields(text: str, *, printf: bool) -> str | None:
    """What ``text`` holds beside its fields, or None if a field may print nothing."""
    if printf:
        text, pattern, marks = text.replace("%%", ""), _PRINTF_CONVERSION, "%"
    else:
        text = text.replace("{{", "").replace("}}", "")
        pattern, marks = _FORMAT_FIELD, "{}"
    rest, fields = pattern.subn("", text)
    if fields == 0 or any(mark in rest for mark in marks):
        return None
    return rest


def _prints_every_field(text: str, *, printf: bool) -> bool:
    """True if ``text`` has a field and every field prints its whole argument."""
    return _beside_fields(text, printf=printf) is not None


def _format_parts(node: exp.Expr) -> tuple[bool, exp.Expr, list[exp.Expr]] | None:
    """Whether ``node`` is printf, its format string and its arguments, if any."""
    if isinstance(node, exp.Format):
        return False, node.this, list(node.expressions)
    if (
        isinstance(node, exp.Anonymous)
        and node.name.lower() in _FORMAT_FUNCTIONS
        and node.expressions
    ):
        return (
            node.name.lower() == "printf",
            node.expressions[0],
            list(node.expressions[1:]),
        )
    return None


def _says_nothing(node: exp.Expr) -> list[exp.Expr] | None:
    """A format call's arguments, when its string is fields and punctuation only.

    ``format('{}', n)`` writes no words of its own, so the string is not typed
    text; ``format('private {}', n)`` does, and is.
    """
    parts = _format_parts(node)
    if parts is None:
        return None
    printf, template, arguments = parts
    if not (isinstance(template, exp.Literal) and template.is_string):
        return None
    rest = _beside_fields(template.name, printf=printf)
    if rest is None or any(character.isalnum() for character in rest):
        return None
    return arguments


# Modelled functions that return some of a list's elements, not all of them.
_ELEMENT_PICKERS: tuple[type[exp.Expr], ...] = tuple(
    cast("type[exp.Expr]", getattr(exp, name))
    for name in (
        "ArrayAny",
        "ArrayExcept",
        "ArrayFilter",
        "ArrayFirst",
        "ArrayIntersect",
        "ArrayLast",
        "ArrayMax",
        "ArrayMin",
        "ArrayRemove",
        "ArraySlice",
        # Joins by a separator a single element never uses.
        "ArrayToString",
        # Returns the keys and drops the values.
        "JSONKeys",
        "JSONKeysAtDepth",
        "JSONRemove",
        "MapDelete",
        "MapKeys",
        "MapPick",
    )
    if hasattr(exp, name)
)


# Specifiers that print a part of the date itself. A time zone or a time of
# day is the same for every date, so it prints nothing stored.
_DATE_PART = re.compile(r"%-?[YymdjBbAaUWuwGVxc]")


def _formats_no_date_part(node: exp.Expr) -> bool:
    """True if ``node`` formats a date with a string that prints none of it."""
    if not isinstance(node, exp.TimeToStr):
        return False
    template = node.args.get("format")
    return not (
        isinstance(template, exp.Literal)
        and template.is_string
        and _DATE_PART.search(template.name.replace("%%", ""))
    )


def _is_unmodelled_function(node: exp.Expr) -> bool:
    """True if ``node`` calls a function sqlglot has no class for.

    ``list_select``, ``json_value`` and their kin pick by arguments the walk
    does not tell from the values, so typed text beside one is withheld.
    """
    return (
        isinstance(node, exp.Anonymous) and node.name.lower() not in _FORMAT_FUNCTIONS
    )


def _formats_typed_argument(
    node: exp.Expr, inner: exp.Expr, scope: Scope | None, ctx: _ResolveCtx
) -> bool:
    """True if ``node`` formats arguments and may return typed text alone.

    The format string decides which arguments appear, and this does not read
    which, so a call is cleared only when every argument is stored and none is
    typed. A format string with a field for its own function is not counted as
    typed text, so ``format('{:.2f}', amount)`` stays clear; one without a field
    is all the result is.
    """
    if isinstance(node, exp.Format):
        printf, template, arguments = False, node.this, node.expressions
    elif isinstance(node, exp.Anonymous) and node.name.lower() in _FORMAT_FUNCTIONS:
        if not node.expressions:
            return True
        printf = node.name.lower() == "printf"
        template, arguments = node.expressions[0], node.expressions[1:]
    else:
        return False
    if not (isinstance(template, exp.Literal) and template.is_string) or not arguments:
        return True
    if not _prints_every_field(template.name, printf=printf) or (
        node is not inner and _under(node, inner, (exp.Select,))
    ):
        # A field that may print nothing, or a nested query whose scope this
        # does not have.
        return True
    # Words in the string beside a count alone would be typed text on its own.
    wordless = _says_nothing(node) is not None
    for argument in arguments:
        typed, stored = _typed_and_stored(argument, scope, ctx)
        # A count stores nothing and is no constant either: it is an answer.
        # Only when it is the whole argument; one beneath a constant is not.
        whole = argument
        while isinstance(whole, (exp.Paren, exp.Cast)):
            whole = whole.this
        if typed or not (stored or (wordless and _is_count(whole))):
            return True
    return False


def _reads_only_tables(scope: Scope | None) -> bool:
    """True if every source ``scope`` selects from is a table in the catalog."""
    return scope is not None and all(
        isinstance(node, exp.Table) and not isinstance(source, Scope)
        for node, source in scope.selected_sources.values()
    )


def _typed_and_stored(
    proj: exp.Expr, scope: Scope | None, ctx: _ResolveCtx, *, numbers: bool = True
) -> tuple[bool, bool]:
    """Whether ``proj`` returns typed text, and whether it reads anything stored.

    A column this cannot follow answers "stored", which leaves the projection
    alone.
    """
    inner = proj.unalias() if isinstance(proj, exp.Alias) else proj
    if _has_uncounted_opaque(inner):
        # What the opaque part returns is unknown. It is stored data only when
        # everything it could read is a table, and nothing typed sits beside it.
        if not _reads_only_tables(scope) or inner.find(exp.Select) is not None:
            return True, False
        beside = inner.copy()
        for opaque in list(beside.find_all(exp.Columns)):
            pattern = opaque.this
            if not (
                isinstance(pattern, exp.Literal)
                or (isinstance(pattern, exp.Star) and not pattern.args.get("replace"))
            ):
                # Anything but a name pattern or a bare star can supply values,
                # as `* REPLACE ('x' AS col)` does.
                return True, False
            if opaque is beside:
                return False, True
            # Its own pattern argument is not typed text it returns.
            opaque.replace(exp.null())
        typed = _states_typed_text(beside, numbers=numbers)
        return typed, not typed
    typed = _states_typed_text(inner, numbers=numbers)
    stored = False
    subscopes: dict[int, Scope] = (
        _subquery_scopes_by_select(scope)
        if scope is not None and inner.find(exp.Select) is not None
        else {}
    )
    if any(
        isinstance(node, exp.Select) and id(node) not in subscopes
        for node in _value_nodes(inner)
    ):
        # A nested query this scope cannot place is one it cannot read.
        return True, False
    for node in _value_nodes(inner):
        if not isinstance(node, exp.SetOperation):
            continue
        # A scalar subquery over a set operation: one typed branch can be the value.
        nested = subscopes.get(id(node))
        nested_typed, nested_stored = (
            _typed_and_stored_at(nested, 0, ctx, numbers=numbers)
            if nested is not None
            else (True, False)
        )
        typed = typed or nested_typed
        stored = stored or nested_stored
    # The same walk the typed text takes, so a nested query's filter is no output.
    for col in (n for n in _value_nodes(inner) if isinstance(n, exp.Column)):
        if _under_predicate(col, inner):
            # A test answers yes or no, whatever the column holds.
            continue
        # A scalar subquery's column reads that subquery's own sources.
        col_scope = _scope_of_column(col, inner, scope, subscopes)
        # `scale * n` consumes a number `scale` names, as it does one written inline.
        col_numbers = numbers and not _under_arithmetic(col, inner)
        from_values = _reads_values(col, col_scope, ctx, numbers=col_numbers)
        if from_values is not None:
            typed = typed or from_values[0]
            stored = stored or from_values[1]
            continue
        source = _source_scope_of(col, col_scope)
        if source is None:
            if _reads_generated_source(col, col_scope):
                # A pivot or a renamed derived table: its columns are made, and
                # nothing here says from what.
                typed = True
            else:
                stored = True
            continue
        # Every position carrying the name, read as the set operation itself
        # names them: a later BY NAME branch can add one the first lacks.
        names = _output_names(source.expression) or []
        answers = [
            _typed_and_stored_at(source, index, ctx, numbers=col_numbers)
            for index, name in enumerate(names)
            if name.lower() == col.name.lower()
        ]
        if not answers:
            # The source is known and the column is not in it: nothing says the
            # value is stored.
            typed = True
        for source_typed, source_stored in answers:
            typed = typed or source_typed
            stored = stored or source_stored
    if any(
        _formats_typed_argument(node, inner, scope, ctx) for node in _value_nodes(inner)
    ):
        # A format string may use one argument and not another, so a constant
        # or typed argument can be all that comes back.
        return True, False
    if typed and any(
        isinstance(
            node,
            (
                exp.Unnest,
                exp.Explode,
                exp.StructExtract,
                exp.Bracket,
                exp.Dot,
                exp.Lambda,
                exp.JSONExtract,
                exp.JSONExtractScalar,
                exp.JSONValue,
            ),
        )
        or isinstance(node, _ELEMENT_PICKERS)
        or _formats_no_date_part(node)
        or _is_unmodelled_function(node)
        for node in _value_nodes(inner)
    ):
        # A list spread over rows, or one field or element picked out of a
        # written value, or a lambda that may ignore its input, or a function
        # the parser does not model: the typed part can come back alone.
        return True, False
    return typed, stored


# A BY NAME branch that does not carry the column asked for. Compared by identity.
_ABSENT: tuple[bool, bool] = (False, False)


def _merged(branches: Sequence[tuple[bool, bool]]) -> tuple[bool, bool]:
    """One output position's answer across the branches that fill it.

    Stored only when every branch is: a single row of constants is a row where
    typed text joined to the column stands alone.
    """
    filling = [branch for branch in branches if branch is not _ABSENT]
    if not filling:
        # No row at all stores nothing; a column no branch carries is left alone.
        return False, bool(branches)
    return (
        any(typed for typed, _ in filling),
        all(stored for _, stored in filling),
    )


def _unwrapped(node: exp.Expr) -> exp.Expr:
    while isinstance(node, (exp.Subquery, exp.Paren)):
        node = node.this
    return node


def _aligns_by_name(node: exp.Expr) -> bool:
    """True if ``node`` is itself a ``BY NAME`` set operation.

    Asked of one node at a time: a positional parent of a ``BY NAME`` union still
    merges its own branches by position.
    """
    node = _unwrapped(node)
    return isinstance(node, exp.SetOperation) and bool(node.args.get("by_name"))


def _output_names(node: exp.Expr) -> list[str] | None:
    """Output names of ``node``, or None if this cannot read them.

    A set operation takes its left side's names, and under ``BY NAME`` adds the
    names only its right side carries.
    """
    node = _unwrapped(node)
    if isinstance(node, exp.Values):
        return _values_names(node)
    if isinstance(node, exp.Select):
        # Only a name the author wrote. sqlglot derives one for an expression
        # (`CAST($acct AS VARCHAR)` reads as `acct`) that DuckDB does not use.
        return [
            proj.alias
            or (proj.name if isinstance(proj, exp.Column) else "")
            or f"?_{position}"
            for position, proj in enumerate(node.selects)
        ]
    if not isinstance(node, exp.SetOperation):
        return None
    names = _output_names(node.left)
    if names is None or not node.args.get("by_name") or isinstance(node, exp.Except):
        return names
    added = _output_names(node.right)
    if added is None:
        return None
    seen = {name.lower() for name in names}
    return names + [name for name in added if name.lower() not in seen]


def _position_of(names: Sequence[str] | None, name: str) -> int | None:
    """Where ``name`` sits in ``names``: -1 if absent, None if this cannot say."""
    if names is None:
        return None
    found = [i for i, known in enumerate(names) if known.lower() == name.lower()]
    if not found:
        return -1
    return found[0] if len(found) == 1 else None


def _typed_and_stored_at(
    source: Scope,
    index: int,
    ctx: _ResolveCtx,
    *,
    numbers: bool = True,
    name: str | None = None,
) -> tuple[bool, bool]:
    """:func:`_resolve_at`, remembered: repeated reads would redo it at each level."""
    if ctx.typed_memo is None:
        return _resolve_at(source, index, ctx, numbers=numbers, name=name)
    key = (id(source), index, name, numbers, ctx.depth, ctx.seen)
    if key not in ctx.typed_memo:
        ctx.typed_memo[key] = _resolve_at(
            source, index, ctx, numbers=numbers, name=name
        )
    return ctx.typed_memo[key]


def _resolve_at(
    source: Scope,
    index: int,
    ctx: _ResolveCtx,
    *,
    numbers: bool = True,
    name: str | None = None,
) -> tuple[bool, bool]:
    """:func:`_typed_and_stored` for nested scope ``source``'s output column.

    The column is ``index``, or ``name`` when a ``BY NAME`` parent asks. Each set
    operation translates between the two for itself, since only it knows whether
    its branches line up by position or by name.
    """
    if ctx.depth <= 0:
        # Too deep to read, which is no evidence the value is stored.
        return True, False
    if id(source) in ctx.seen:
        return False, True
    inner_ctx = replace(ctx, depth=ctx.depth - 1, seen=ctx.seen | {id(source)})
    expression = _unwrapped(source.expression)
    by_name = bool(source.union_scopes) and _aligns_by_name(expression)
    if by_name and name is None:
        names = _output_names(expression)
        if names is None or index >= len(names):
            return False, True
        name = names[index]
    elif not by_name and name is not None:
        position = _position_of(_output_names(expression), name)
        if position is None:
            return False, True
        if position < 0:
            return _ABSENT
        index, name = position, None
    if source.union_scopes:
        # EXCEPT returns its left side's values alone.
        branches = (
            source.union_scopes[:1]
            if isinstance(expression, exp.Except)
            else source.union_scopes
        )
        return _merged([
            _typed_and_stored_at(branch, index, inner_ctx, numbers=numbers, name=name)
            for branch in branches
        ])
    if isinstance(expression, exp.Values):
        return _values_typed_and_stored(
            expression, index, source.parent or source, inner_ctx, numbers=numbers
        )
    if not isinstance(expression, exp.Select) or index >= len(expression.selects):
        return False, True
    return _typed_and_stored(
        expression.selects[index], source, inner_ctx, numbers=numbers
    )


def _names_unreadable(side: exp.Expr, ctes: set[str]) -> bool:
    """True if the names ``side`` gives a ``BY NAME`` merge cannot be predicted."""
    side = _unwrapped(side)
    if isinstance(side, exp.SetOperation):
        if side.args.get("by_name"):
            return _names_unreadable(side.left, ctes) or _names_unreadable(
                side.right, ctes
            )
        # A positional merge takes its names from its first branch.
        return _names_unreadable(side.left, ctes)
    if not isinstance(side, exp.Select):
        return _output_names(side) is None
    for proj in side.selects:
        if proj.alias or (isinstance(proj, exp.Column) and not proj.is_star):
            continue
        if not proj.is_star:
            return True
        # A star is named by expansion only when it expands tables.
        sources: list[exp.Expr] = [
            cast(exp.Expr, part.this)
            for part in cast(
                "list[exp.Expr | None]",
                [side.args.get("from_"), *(side.args.get("joins") or [])],
            )
            if part is not None
        ]
        if not sources or any(
            not isinstance(source, exp.Table)
            or source.args.get("pivots")
            or (not source.db and source.name.lower() in ctes)
            for source in sources
        ):
            return True
    return False


def _by_name_over_unnamed(written: exp.Expr) -> bool:
    """True if a ``BY NAME`` set operation has a projection the author left unnamed.

    DuckDB aligns such a column by a name it derives, which this cannot predict.
    """
    ctes = {cte.alias.lower() for cte in written.find_all(exp.CTE)}
    return any(
        _names_unreadable(operation.left, ctes)
        or _names_unreadable(operation.right, ctes)
        for operation in written.find_all(exp.SetOperation)
        if operation.args.get("by_name")
    )


def typed_only_outputs(
    tree: exp.Expr, snapshot: SchemaSnapshot, *, written: exp.Expr | None = None
) -> list[tuple[str, bool]]:
    """Each output column's name, and whether it holds nothing but typed text.

    For a redacted export of a saved report, whose receipt withholds the SQL and
    the parameter values: a column that only repeats them would publish both.
    Branches merge by position, or by name under ``UNION BY NAME``, as SQL does.
    Empty when the query cannot be read, which the caller must not take as clear.

    ``written`` is the query before star expansion, which also gives every
    projection an alias. Where the two project the same number of columns the
    names come from it, so an unaliased expression stays unnamed (``?_N``).
    """
    ctx = _ResolveCtx(
        snapshot=snapshot,
        sql_for_log="",
        depth=_MAX_SCOPE_DEPTH,
        seen=frozenset(),
        strict=False,
        shadowed=_scope_source_names(tree),
        typed_memo={},
    )
    try:
        root = build_scope(tree)
    except Exception as e:  # sqlglot raises untyped errors on exotic ASTs
        logger.debug(f"sql_lineage: scope analysis unavailable ({type(e).__name__})")
        return []
    names = _output_names(tree)
    if root is None or names is None:
        return []
    if written is not None and _by_name_over_unnamed(written):
        return []
    as_written = _output_names(written) if written is not None else None
    if as_written is None or len(as_written) != len(names):
        as_written = names
    outputs: list[tuple[str, bool]] = []
    for position, name in enumerate(as_written):
        typed, stored = _typed_and_stored_at(root, position, ctx)
        outputs.append((name, typed and not stored))
    return outputs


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

    For deciding whether a caller may ask the question at all, so columns that
    cannot be named are CRITICAL.
    """
    read = input_columns(tree, expanded, snapshot)
    if read is None:
        return Tier.CRITICAL
    return max((_input_column_tier(key) for key in read), default=Tier.LOW)


def input_columns(
    tree: exp.Expr, expanded: exp.Expr, snapshot: SchemaSnapshot
) -> set[tuple[str, str, str]] | None:
    """Every catalog column a query reads, filters included; None if unknowable.

    Errs toward more: a name resolves to every same-named column of every table
    in the query. ``tree`` is the query as written and ``expanded`` its
    ``expand_star`` form; ``qualify`` drops ``NATURAL`` and ``USING``, and only
    it names the columns behind ``*``.
    """
    # Star expansion is what `expanded` is for, so only its leftovers count.
    written = tree.copy()
    for star in list(written.find_all(exp.Star)):
        projection = star.parent if isinstance(star.parent, exp.Column) else star
        if isinstance(projection.parent, exp.Select):
            projection.replace(exp.Literal.number(1))
    if _reads_unnamed_columns(written) or _reads_unnamed_columns(expanded):
        return None

    columns: dict[str, list[tuple[str, str, str]]] = {}
    tables = tables_in_scope(tree, snapshot)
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
        return None
    if names - columns.keys() - derived - derived_binders:
        return None
    return {key for name in names | qualifiers for key in columns.get(name, ())}


def _input_column_tier(key: tuple[str, str, str]) -> Tier:
    """A column's tier as a question's subject; undeclared raw/prep counts High."""
    schema, table, column = key
    if schema in _INTERNAL_SCHEMAS:
        declared = INTERNAL_CRITICAL.get((schema, table), {}).get(column)
        return declared.tier if declared is not None else Tier.HIGH
    data_class = column_class(key)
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
    """(schema, table) -> {column: DataClass}, from the in-tree reports.

    Reports declare each column's class on @report (ADR-013); lineage can't
    derive them because SQLMesh deploys reports.* as `SELECT *` pointers. The
    runners are imported lazily to avoid a privacy<->reports import cycle and
    to keep the CLI cold-start path from eagerly loading them.

    Coverage (package reports): this maps only the in-tree ``ALL_REPORTS``
    runners. The framework also ships
    ``discover_reports()`` (``reports/_framework/registry.py``) for
    package-contributed ``@report`` runners, but that scanner is NOT wired
    into the live server yet, so no ``reports.*`` view outside
    ``ALL_REPORTS`` can be deployed today. When
    package-report discovery IS wired in (M2M), it MUST feed this map too —
    otherwise a package report with an undeclared CRITICAL column resolves to
    the unmasked ``AGGREGATE`` fallback, reopening the masking hole this
    module closes.
    Backstop: ``test_reports_classification.py`` fails if any *deployed*
    ``reports.*`` view is uncovered here.
    """
    from moneybin.reports._framework.registry import spec_of
    from moneybin.reports.definitions import ALL_REPORTS

    out: dict[tuple[str, str], dict[str, DataClass]] = {}
    for runner in ALL_REPORTS:
        spec = spec_of(runner)
        # A dynamic report is not graph-backed, so it has no (schema, table) to
        # key on. Its classes live in app.user_reports and reach redaction
        # through its synthesized spec, never through this view-keyed map.
        if spec.view is None:
            continue
        out[(spec.view.schema, spec.view.name)] = dict(spec.classes)
    return out
