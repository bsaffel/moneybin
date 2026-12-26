"""Integration test: TransformService.apply() must reflect NEW raw data.

Regression guard for the "refresh only plans, never runs" bug: the routine
refresh path (`TransformService.apply()`) drove SQLMesh via `ctx.plan()`, which
only re-materializes models whose *definition* changed. A second data load (e.g.
linking/pulling a second institution the same day) changed no model definition,
so the lone FULL model `core.dim_accounts` was never rebuilt and the new
institution's accounts never appeared — even though `raw.*`/`prep.*` had them.

The fix wires SQLMesh's data-processing command into apply() so a second apply
after new raw rows updates the materialized dimension.
"""

from __future__ import annotations

import logging
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlmesh import Context
from sqlmesh.core.config.connection import BaseDuckDBConnectionConfig

from moneybin.database import Database, sqlmesh_context
from moneybin.orchestration.refresh import refresh
from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo
from moneybin.services.investment_matching_service import InvestmentMatchingService
from moneybin.services.rate_backfill import RateBackfillResult
from moneybin.services.transform_service import TransformService
from moneybin.sqlmesh_registry import relations_downstream_of
from moneybin.tables import EXCHANGE_RATES
from tests.moneybin.db_helpers import link_raw_accounts

pytestmark = pytest.mark.integration

# Every refresh step that needs no network or connected sheet.
_LOCAL_STEPS = ["match", "transform", "categorize", "identity"]


@pytest.mark.slow
def test_sqlmesh_context_silences_sqlglot_transpile_warnings(db: Database) -> None:
    """Dialect-fidelity warnings from sqlglot must be suppressed in the boundary.

    sqlglot emits WARNING-level noise like 'REGEXP_REPLACE with non-literal
    position' while generating SQL for our models. We only ever target DuckDB
    (no cross-dialect transpile), so these are non-actionable and spam stderr 6×
    on every transform. They must be quieted within sqlmesh_context.
    """
    with sqlmesh_context(db):
        assert logging.getLogger("sqlglot").getEffectiveLevel() >= logging.ERROR


def _insert_plaid_account(
    db: Database,
    *,
    native_key: str,
    canonical_id: str,
    institution_name: str,
    account_type: str,
    mask: str,
    source_origin: str,
    extracted_at: str,
) -> None:
    """Seed one Plaid raw account plus its accepted canonical link.

    Mirrors what a real sync pull produces: a raw.plaid_accounts row keyed by
    (native account_id, source_origin=item_id) and an accepted source_native
    row in app.account_links mapping it to a canonical id.
    """
    db.execute(
        """
        INSERT INTO raw.plaid_accounts
            (source_account_key, account_type, account_subtype, institution_name,
             mask, source_file, source_type, source_origin,
             extracted_at, loaded_at)
        VALUES (?, ?, NULL, ?, ?, '/tmp/sync.json', 'plaid', ?,
                ?::TIMESTAMP, ?::TIMESTAMP)
        """,  # test fixture, not executing user SQL
        [
            native_key,
            account_type,
            institution_name,
            mask,
            source_origin,
            extracted_at,
            extracted_at,
        ],
    )
    db.execute(
        """
        INSERT INTO app.account_links
            (link_id, account_id, ref_kind, ref_value, source_type,
             source_origin, status, decided_by, decided_at)
        VALUES (?, ?, 'source_native', ?, 'plaid', ?, 'accepted', 'auto',
                CURRENT_TIMESTAMP)
        """,  # test fixture, not executing user SQL
        [f"link-{native_key}", canonical_id, native_key, source_origin],
    )


def _write_restate_regression_models(root: Path, *, include_view_column: bool) -> None:
    """Write a minimal project with one FULL model and one dependent VIEW."""
    models = root / "models"
    models.mkdir(parents=True, exist_ok=True)
    (models / "items.sql").write_text(
        """
        MODEL (
          name core.restate_items,
          kind FULL,
          grain id
        );

        SELECT id FROM raw.restate_items
        """
    )
    view_model = """
        MODEL (
          name reports.restate_items,
          kind VIEW
        );

        SELECT id FROM core.restate_items
        """
    if include_view_column:
        view_model = """
        MODEL (
          name reports.restate_items,
          kind VIEW
        );

        SELECT id, id AS copy_id FROM core.restate_items
        """
    (models / "items_view.sql").write_text(view_model)


def _point_transform_at(monkeypatch: pytest.MonkeyPatch, sqlmesh_root: Path) -> None:
    """Use a minimal non-investment DAG for SQLMesh-stage integration checks."""

    @contextmanager
    def test_sqlmesh_context(database: Database):  # type: ignore[no-untyped-def]
        with sqlmesh_context(database, sqlmesh_root=sqlmesh_root) as context:
            yield context

    def skip_refresh_views(_db: object) -> None:
        return None

    monkeypatch.setattr(
        "moneybin.services.transform_service.sqlmesh_context", test_sqlmesh_context
    )
    monkeypatch.setattr(
        "moneybin.services.transform_service.refresh_views", skip_refresh_views
    )


@pytest.mark.slow
def test_apply_restates_full_models_after_a_view_only_plan_change(
    db: Database, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A changed VIEW cannot suppress the FULL rebuild needed for new raw rows."""
    sqlmesh_root = tmp_path / "sqlmesh"
    _write_restate_regression_models(sqlmesh_root, include_view_column=False)

    _point_transform_at(monkeypatch, sqlmesh_root)
    db.execute("CREATE TABLE raw.restate_items (id INTEGER)")
    db.execute("INSERT INTO raw.restate_items VALUES (1)")
    assert TransformService(db)._apply_sqlmesh().applied is True  # pyright: ignore[reportPrivateUsage]  # real SQLMesh-only stage with a minimal non-investment DAG

    _write_restate_regression_models(sqlmesh_root, include_view_column=True)
    db.execute("INSERT INTO raw.restate_items VALUES (2)")

    assert TransformService(db)._apply_sqlmesh().applied is True  # pyright: ignore[reportPrivateUsage]  # real SQLMesh-only stage with a minimal non-investment DAG
    assert db.execute("SELECT id FROM core.restate_items ORDER BY id").fetchall() == [
        (1,),
        (2,),
    ]


@pytest.mark.slow
def test_apply_does_not_restate_after_a_fresh_plan(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A fresh SQLMesh-stage plan materializes FULL models without a follow-up restate."""
    plan_calls: list[dict[str, object]] = []
    original_plan = Context.plan

    def record_plan(self: Context, *args: Any, **kwargs: Any) -> Any:
        plan_calls.append(kwargs)
        return original_plan(self, *args, **kwargs)

    monkeypatch.setattr(Context, "plan", record_plan)
    _insert_plaid_account(
        db,
        native_key="a-native-checking",
        canonical_id="canonA00000001",
        institution_name="Bank A",
        account_type="depository",
        mask="0000",
        source_origin="item_a",
        extracted_at="2026-06-01 12:00:00",
    )

    result = TransformService(db)._apply_sqlmesh()  # pyright: ignore[reportPrivateUsage]  # verify real initial SQLMesh plan without prior prerequisite bootstrap

    assert result.applied, f"fresh apply failed: {result.error}"
    assert plan_calls == [{"no_prompts": True}]
    assert db.execute("SELECT COUNT(*) FROM core.dim_accounts").fetchone() == (1,)


@pytest.mark.slow
def test_apply_reflects_second_data_load(db: Database) -> None:
    """A second apply() after new raw rows must surface the new accounts.

    Reproduces the real flow: link/pull institution A (apply), then link/pull
    institution B the same day (apply again). Both institutions' accounts must
    appear in core.dim_accounts after the second apply.
    """
    # First pull: institution A.
    _insert_plaid_account(
        db,
        native_key="a-native-checking",
        canonical_id="canonA00000001",
        institution_name="Bank A",
        account_type="depository",
        mask="0000",
        source_origin="item_a",
        extracted_at="2026-06-01 12:00:00",
    )
    first = TransformService(db).apply()
    assert first.applied, f"first apply failed: {first.error}"

    institutions_after_first = {
        row[0]
        for row in db.execute(
            "SELECT institution_name FROM core.dim_accounts"
        ).fetchall()
    }
    assert institutions_after_first == {"Bank A"}, (
        f"sanity: first apply should materialize Bank A, got {institutions_after_first}"
    )

    # Second pull, same day: institution B (new raw rows, no model-definition change).
    _insert_plaid_account(
        db,
        native_key="b-native-checking",
        canonical_id="canonB00000001",
        institution_name="Bank B",
        account_type="depository",
        mask="0000",
        source_origin="item_b",
        extracted_at="2026-06-01 12:05:00",
    )
    second = TransformService(db).apply()
    assert second.applied, f"second apply failed: {second.error}"

    institutions_after_second = {
        row[0]
        for row in db.execute(
            "SELECT institution_name FROM core.dim_accounts"
        ).fetchall()
    }
    assert institutions_after_second == {"Bank A", "Bank B"}, (
        "second apply() did not surface the newly-pulled institution; "
        f"core.dim_accounts shows {institutions_after_second}"
    )


@pytest.fixture
def project_loads(monkeypatch: pytest.MonkeyPatch) -> list[None]:
    """One entry per SQLMesh project load, recorded where the seconds are spent."""
    loads: list[None] = []
    original_load = Context.load

    def record_load(self: Context, *args: Any, **kwargs: Any) -> Any:
        loads.append(None)
        return original_load(self, *args, **kwargs)

    monkeypatch.setattr(Context, "load", record_load)
    return loads


@pytest.mark.slow
def test_refresh_loads_the_sqlmesh_project_once(
    db: Database, project_loads: list[None]
) -> None:
    """Investment preparation and the rebuild share one project load."""
    _insert_plaid_account(
        db,
        native_key="a-native-checking",
        canonical_id="canonA00000001",
        institution_name="Bank A",
        account_type="depository",
        mask="0000",
        source_origin="item_a",
        extracted_at="2026-06-01 12:00:00",
    )
    assert refresh(db, steps=_LOCAL_STEPS).applied
    project_loads.clear()

    assert refresh(db, steps=_LOCAL_STEPS).applied

    assert len(project_loads) == 1


@pytest.mark.slow
@pytest.mark.parametrize("failing_step", ["matching", "rebuild"])
def test_failed_step_closes_the_shared_context_and_leaves_the_database_usable(
    db: Database, monkeypatch: pytest.MonkeyPatch, failing_step: str
) -> None:
    """A failure on either side of the shared load must not strand its cursor."""

    def fail(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("injected")

    with monkeypatch.context() as broken:
        if failing_step == "matching":
            broken.setattr(InvestmentMatchingService, "run", fail)
        else:
            # Bootstrap runs a selection; only the rebuild runs everything.
            original_run = Context.run

            def fail_rebuild(self: Context, *args: Any, **kwargs: Any) -> Any:
                if "select_models" not in kwargs:
                    fail()
                return original_run(self, *args, **kwargs)

            broken.setattr(Context, "run", fail_rebuild)
        assert not TransformService(db).apply().applied

    assert BaseDuckDBConnectionConfig._data_file_to_adapter == {}  # pyright: ignore[reportPrivateUsage]  # where the context registers its adapter
    db.execute("CREATE TABLE app.after_failure (id INTEGER)")
    db.checkpoint("post_transform")
    assert TransformService(db).apply().applied


def _rate_reader_rows(db: Database) -> dict[str, list[tuple[Any, ...]]]:
    """Every relation that reads exchange rates, minus its rebuild timestamps."""
    contents: dict[str, list[tuple[Any, ...]]] = {}
    for name in sorted(relations_downstream_of(EXCHANGE_RATES.full_name)):
        schema, table = name.split(".")
        if schema == "raw":
            continue
        columns = db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? "
            "AND data_type NOT LIKE 'TIMESTAMP%' ORDER BY ordinal_position",
            [schema, table],
        ).fetchall()
        selected = ", ".join(f'"{column}"' for (column,) in columns)
        contents[name] = db.execute(
            f"SELECT {selected} FROM {name} ORDER BY ALL"  # noqa: S608  # registry names and catalog columns, test-only
        ).fetchall()
    return contents


@pytest.mark.slow
def test_new_rates_convert_the_same_as_a_full_build(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Rebuilding only the rate readers leaves nothing for a full build to change."""
    ProfileSettingsRepo(db).set_home_currency("USD", actor="test")
    db.execute(
        """
        INSERT INTO raw.ofx_accounts
            (source_account_key, account_type, source_file, extracted_at,
             source_type, source_origin)
        VALUES ('eur_account', 'CHECKING', 'eur.ofx', '2026-01-09 12:00:00',
                'ofx', 'bank_a')
        """
    )
    db.execute(
        """
        INSERT INTO raw.ofx_balances
            (source_account_key, statement_end_date, statement_end_source_date,
             ledger_balance, ledger_balance_date, ledger_balance_source_date,
             source_file, extracted_at, source_type, source_origin, currency_code)
        VALUES ('eur_account', '2026-01-09', '2026-01-09', 100.00, '2026-01-09',
                '2026-01-09', 'eur.ofx', '2026-01-09 12:00:00', 'ofx', 'bank_a', 'EUR')
        """
    )
    link_raw_accounts(db)

    def write_rate(database: Database) -> tuple[RateBackfillResult, None]:
        database.execute(
            """
            INSERT INTO raw.exchange_rates
                (from_currency, to_currency, rate_date, rate, source_type)
            VALUES ('EUR', 'USD', '2026-01-09', 1.25, 'frankfurter')
            """
        )
        return RateBackfillResult(rates_written=1, pairs_failed=()), None

    monkeypatch.setattr("moneybin.orchestration.refresh._run_rates_step", write_rate)
    assert refresh(db, steps=[*_LOCAL_STEPS, "rates"]).applied
    assert TransformService(db).freshness().pending is False

    narrow = _rate_reader_rows(db)
    assert db.execute(
        "SELECT DISTINCT rate FROM core.fct_exchange_rates_daily "
        "WHERE from_currency = 'EUR' AND to_currency = 'USD'"
    ).fetchall() == [(Decimal("1.25"),)]
    assert TransformService(db).apply().applied
    assert _rate_reader_rows(db) == narrow


def _write_demotion_models(root: Path, *, include_view: bool) -> None:
    """A FULL base model, and optionally a VIEW over it."""
    models = root / "models"
    models.mkdir(parents=True, exist_ok=True)
    (models / "base.sql").write_text(
        """
        MODEL (
          name core.demotion_base,
          kind FULL,
          grain id
        );

        SELECT id FROM raw.demotion_base
        """
    )
    view = models / "queue.sql"
    if include_view:
        view.write_text(
            """
            MODEL (
              name core.demotion_queue,
              kind VIEW
            );

            SELECT id FROM core.demotion_base
            """
        )
    else:
        view.unlink()


def _core_views(db: Database) -> set[str]:
    rows = db.execute(
        "SELECT view_name FROM duckdb_views() WHERE schema_name = 'core'"
    ).fetchall()
    return {row[0] for row in rows}


@pytest.mark.slow
def test_apply_drops_a_view_whose_model_was_removed(
    db: Database, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Refresh removes a deleted model's view from an existing database.

    categorizable-transactions.md R8 retires core.uncategorized_queue with no
    migration, relying on SQLMesh demoting a model absent from the new plan.
    sqlmesh_context builds its Config in code, so this project runs under the
    same configuration as the real one, through the path refresh takes.
    """
    sqlmesh_root = tmp_path / "sqlmesh"
    _write_demotion_models(sqlmesh_root, include_view=True)
    _point_transform_at(monkeypatch, sqlmesh_root)
    db.execute("CREATE TABLE raw.demotion_base (id INTEGER)")
    db.execute("INSERT INTO raw.demotion_base VALUES (1)")

    assert TransformService(db)._apply_sqlmesh().applied is True  # pyright: ignore[reportPrivateUsage]  # real SQLMesh-only stage with a minimal non-investment DAG
    assert "demotion_queue" in _core_views(db)

    _write_demotion_models(sqlmesh_root, include_view=False)
    assert TransformService(db)._apply_sqlmesh().applied is True  # pyright: ignore[reportPrivateUsage]  # real SQLMesh-only stage with a minimal non-investment DAG

    assert "demotion_queue" not in _core_views(db)
    assert db.execute("SELECT id FROM core.demotion_base").fetchall() == [(1,)]
