"""SQLMesh seed materialization + the views that expose seeded data.

Seeds are managed by SQLMesh (``seeds.*`` schema, populated from CSV). The
canonical resolved dimensions — categories and merchants — are exposed as
``core.dim_categories`` and ``core.dim_merchants``. The resolved provider
category-source bridge is exposed as ``core.bridge_category_source_map``.
These views are also declared as SQLMesh models in
``src/moneybin/sqlmesh/models/core/dim_*.sql`` and ``bridge_category_source_map.sql``
(the canonical definitions). ``refresh_views`` installs the live views during
database initialization and reinstalls them after SQLMesh applies a plan or
restates models. Its projections must match the SQLMesh models, and must resolve
over ``seeds.*`` tables that a transform has yet to rebuild in their current shape.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from moneybin.database import has_column
from moneybin.sql.category_class import CATEGORY_CLASS_FROM_ID_CASE_SQL
from moneybin.tables import (
    BRIDGE_CATEGORY_SOURCE_MAP,
    CATEGORIES,
    CATEGORY_OVERRIDES,
    CATEGORY_SOURCE_MAP,
    MERCHANTS,
    SEED_CATEGORIES,
    SEED_CATEGORY_SOURCE_MAP,
    SEED_EXCHANGE_MIC_MAP,
    USER_CATEGORIES,
    USER_MERCHANTS,
)

if TYPE_CHECKING:
    from moneybin.database import Database

logger = logging.getLogger(__name__)


_SEED_MODELS: list[str] = [
    SEED_CATEGORIES.full_name,
    SEED_CATEGORY_SOURCE_MAP.full_name,
    SEED_EXCHANGE_MIC_MAP.full_name,
]

# Seeds ``_ensure_seed_tables_exist`` stubs as empty tables until SQLMesh runs.
SEED_PLACEHOLDERS = (SEED_CATEGORIES, SEED_CATEGORY_SOURCE_MAP)

# Registered SQLMesh models that `db init` creates before any transform has
# run: ``refresh_views`` builds the three ``core`` dims directly via DuckDB and
# ``materialize_seeds`` plans every model in ``_SEED_MODELS``. Their presence is
# therefore no evidence that a SQLMesh apply ever happened — everything else in
# the registered set is.
#
# Spread from ``_SEED_MODELS`` rather than re-listing the seeds: a hand-written
# copy silently omitted ``seeds.exchange_mic_map``, which made
# ``never_built`` False on a freshly-initialized profile and failed the doctor
# on a healthy first run. Consumed by ``sqlmesh_registry.model_presence``;
# pinned against a real ``init_db`` by
# ``test_init_created_models_matches_what_a_real_db_init_builds``.
INIT_CREATED_MODELS: frozenset[str] = frozenset({
    CATEGORIES.full_name,
    MERCHANTS.full_name,
    BRIDGE_CATEGORY_SOURCE_MAP.full_name,
    *_SEED_MODELS,
})


def materialize_seeds(db: Database) -> None:
    """Materialize all SQLMesh seed models, then (re)create the dim views.

    Idempotent. Safe to call from ``db init``, ``transform seed``, and
    ``transform apply``.
    """
    from moneybin.database import sqlmesh_context

    if _SEED_MODELS:
        logger.info("Materializing seed models")
        try:
            _drop_seed_placeholders(db)
            with sqlmesh_context(db) as ctx:
                ctx.plan(auto_apply=True, no_prompts=True, select_models=_SEED_MODELS)
        except BaseException as error:
            # Ctrl-C included: the placeholders may be gone, so the dim views
            # would not resolve for the rest of this connection.
            _restore_seed_placeholders(db, error)
            raise

    refresh_views(db)


def _restore_seed_placeholders(db: Database, error: BaseException) -> None:
    """Recreate the seed placeholders after ``error`` interrupted materialization.

    A restore failure leaves ``error`` primary for the caller to re-raise; only
    a cancellation during the restore outranks an ordinary ``error``.
    """
    try:
        refresh_views(db)
    except BaseException as restore_error:  # the caller re-raises the original
        logger.warning(
            "Seed setup is incomplete; run 'moneybin transform seed' to finish it"
        )
        if isinstance(error, Exception) and not isinstance(restore_error, Exception):
            raise


def _drop_seed_placeholders(db: Database) -> None:
    """Drop empty placeholder seed tables so SQLMesh can promote its views there.

    SQLMesh exposes each seed as a VIEW. A BASE TABLE under a seed name is only
    ever MoneyBin's empty placeholder (``_ensure_seed_tables_exist``); left
    in place, SQLMesh drops it itself and logs a warning.
    """
    for table in SEED_PLACEHOLDERS:
        is_base_table = db.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_catalog = current_database() "
            "AND table_schema = ? AND table_name = ? AND table_type = 'BASE TABLE'",
            [table.schema, table.name],
        ).fetchone()
        if is_base_table:
            db.execute(f"DROP TABLE {table.full_name}")  # TableRef constant


def _ensure_seed_tables_exist(db: Database) -> None:
    """Create the categories seed table if it doesn't exist yet.

    In production, SQLMesh has already created and populated this table —
    the CREATE TABLE IF NOT EXISTS call is a no-op. In fresh test DBs (where
    SQLMesh hasn't run), the empty table lets ``refresh_views`` assemble the
    ``core.dim_categories`` view without hitting a CatalogException on the
    missing source.
    """
    db.execute("CREATE SCHEMA IF NOT EXISTS seeds")
    db.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {SEED_CATEGORIES.full_name} (
            category_id VARCHAR PRIMARY KEY,
            category VARCHAR,
            subcategory VARCHAR,
            description VARCHAR,
            class VARCHAR
        )
        """  # SEED_CATEGORIES is a TableRef constant, not user input
    )
    db.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {SEED_CATEGORY_SOURCE_MAP.full_name} (
            source_type VARCHAR,
            source_category_code VARCHAR,
            source_subcategory_code VARCHAR,
            code_level VARCHAR,
            category_id VARCHAR,
            source_taxonomy_version VARCHAR
        )
        """  # SEED_CATEGORY_SOURCE_MAP is a TableRef constant, not user input
    )


def refresh_views(db: Database) -> None:
    """Create or replace the resolved category and merchant views. Idempotent."""
    _ensure_seed_tables_exist(db)

    # An empty placeholder made by an earlier release has no `class` column and
    # stays until the first transform; derive it from the category_id there.
    seed_class_expr = (
        "s.class"
        if has_column(db, SEED_CATEGORIES, "class")
        else f"({CATEGORY_CLASS_FROM_ID_CASE_SQL}) AS class"
    )
    db.execute(
        f"""
        CREATE OR REPLACE VIEW {CATEGORIES.full_name} AS
        SELECT
            s.category_id,
            s.category,
            s.subcategory,
            s.description,
            {seed_class_expr},
            true AS is_default,
            COALESCE(o.is_active, true) AS is_active,
            NULL::TIMESTAMPTZ AS created_at,
            o.updated_at
        FROM {SEED_CATEGORIES.full_name} s
        LEFT JOIN {CATEGORY_OVERRIDES.full_name} o USING (category_id)
        UNION
        SELECT
            category_id,
            category,
            subcategory,
            description,
            class,
            false AS is_default,
            is_active,
            created_at,
            updated_at
        FROM {USER_CATEGORIES.full_name}
        """  # noqa: S608  # all interpolated names are TableRef constants or the category_class module constant, not user input
    )

    # Build the two-tier category-source bridge. Mirrors
    # src/moneybin/sqlmesh/models/core/bridge_category_source_map.sql — a user row for
    # (source_type, source_origin, source_category_code,
    # source_subcategory_code) always wins over the seed default; seed rows
    # are provider-wide, so their source_origin is ''.
    #
    # The seed table is SQLMesh-managed, so _ensure_seed_tables_exist's CREATE
    # TABLE IF NOT EXISTS is a no-op on an existing database and the column
    # only lands once `transform apply` runs. Database.__init__ calls
    # refresh_views() on every open, well before that — so referencing the
    # column unconditionally would raise BinderException on the first open
    # after upgrading, bricking every entry point with no self-heal path
    # (opening the database is itself a prerequisite for running
    # `transform apply`). Guarded the same way the `class` column above is.
    # COALESCE(..., '') additionally guards a blank CSV cell round-tripping
    # as NULL rather than the '' "no subcategory" sentinel that
    # app.category_source_map's NOT NULL DEFAULT '' always holds.
    seed_subcategory_expr = (
        "COALESCE(s.source_subcategory_code, '')"
        if has_column(db, SEED_CATEGORY_SOURCE_MAP, "source_subcategory_code")
        else "''"
    )
    db.execute(
        f"""
        CREATE OR REPLACE VIEW {BRIDGE_CATEGORY_SOURCE_MAP.full_name} AS
        SELECT
            s.category_id,
            s.source_type,
            '' AS source_origin,
            s.source_category_code,
            {seed_subcategory_expr} AS source_subcategory_code,
            s.code_level,
            s.source_taxonomy_version,
            true AS is_default
        FROM {SEED_CATEGORY_SOURCE_MAP.full_name} s
        WHERE NOT EXISTS (
            SELECT 1 FROM {CATEGORY_SOURCE_MAP.full_name} a
            WHERE a.source_type = s.source_type
            AND a.source_origin = ''
            AND a.source_category_code = s.source_category_code
            AND a.source_subcategory_code = {seed_subcategory_expr}
        )
        UNION ALL
        SELECT
            category_id,
            source_type,
            source_origin,
            source_category_code,
            source_subcategory_code,
            code_level,
            source_taxonomy_version,
            false AS is_default
        FROM {CATEGORY_SOURCE_MAP.full_name}
        """  # noqa: S608  # all interpolated names are TableRef constants, not user input
    )

    db.execute(
        f"""
        CREATE OR REPLACE VIEW {MERCHANTS.full_name} AS
        SELECT
            um.merchant_id, um.category_id,
            um.raw_pattern, um.match_type, um.canonical_name,
            COALESCE(dc.category, um.category) AS category,
            COALESCE(dc.subcategory, um.subcategory) AS subcategory,
            um.created_by, um.exemplars, um.created_at, um.updated_at
        FROM {USER_MERCHANTS.full_name} AS um
        LEFT JOIN {CATEGORIES.full_name} AS dc ON um.category_id = dc.category_id
        """  # noqa: S608  # all interpolated names are TableRef constants, not user input
    )
