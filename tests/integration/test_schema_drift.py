"""Integration test: an outdated profile is rebuilt on open.

Builds a SQLMesh-applied DB via ImportService and simulates a drifted live
view, then asserts ``rebuild_outdated_models`` walks the full self-heal flow:
detect drift → refresh → prerequisite-aware apply → re-verify. End-to-end
"heal restores drift" relies on a real SQLMesh model-fingerprint change
(the production trigger) which needs a copy of the model tree;
``test_open_after_v089_rebuilds_views_built_on_the_old_column`` makes one. The
first test guarantees the boot helper runs the heal pipeline under a live SQLMesh
context and surfaces a clear error when the heal cannot resolve the
divergence.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import duckdb
import pytest

from moneybin.database import Database, SchemaDriftError
from moneybin.services.import_request import ImportRequest

FIXTURES_DIR = Path(__file__).parent.parent / "fixtures" / "tabular"


@pytest.mark.integration
def test_rebuild_that_cannot_resolve_drift_raises(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Boot self-heal reaches the real SQLMesh apply through its prerequisites."""
    from moneybin.orchestration.model_rebuild import rebuild_outdated_models
    from moneybin.services.import_service import ImportService
    from moneybin.services.transform_service import ApplyResult, TransformService

    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"

    db_path = tmp_path / "drift.duckdb"
    db = Database(db_path, secret_store=secret_store, read_only=False)

    # sqlmesh_context() reads get_settings().database.path to key the
    # adapter cache. Point it at this test DB so SQLMesh reuses the
    # encrypted connection. get_database() (called by the boot helper)
    # also reads get_settings() for the path and instantiates a fresh
    # SecretStore() — patch SecretStore so the boot helper finds the same
    # encryption key without hitting the real keyring.
    mock_settings = MagicMock()
    mock_settings.database.path = db_path
    monkeypatch.setattr("moneybin.database.get_settings", lambda: mock_settings)
    monkeypatch.setattr("moneybin.database.SecretStore", lambda: secret_store)

    fixture = FIXTURES_DIR / "standard.csv"
    assert fixture.exists(), f"missing fixture: {fixture}"

    result = ImportService(db).import_file(
        fixture, ImportRequest(new_account="checking", confirm=True)
    )
    assert result.core_tables_rebuilt, "transforms must run to materialize core.*"

    # Simulate live-view drift by replacing the SQLMesh-managed view with
    # one that omits account_name. The underlying physical snapshot is
    # untouched, but the view's frozen column list now diverges from
    # EXPECTED_CORE_COLUMNS.
    db.execute(
        "CREATE OR REPLACE TABLE core._dim_accounts_drift AS "
        "SELECT * EXCLUDE (account_name) FROM core.dim_accounts"
    )
    db.execute("DROP VIEW core.dim_accounts")
    db.execute(
        "CREATE VIEW core.dim_accounts AS SELECT * FROM core._dim_accounts_drift"
    )
    db.close()

    # Wrap both phases so the assertion proves the safe boundary reached SQLMesh.
    apply_calls = 0
    sqlmesh_calls = 0
    original_apply = TransformService.apply
    original_sqlmesh = TransformService._apply_sqlmesh  # pyright: ignore[reportPrivateUsage]  # observe the real SQLMesh phase

    def _counting_apply(
        self: TransformService, *, actor: str = "system"
    ) -> ApplyResult:
        nonlocal apply_calls
        apply_calls += 1
        assert actor == "system:model_rebuild"
        return original_apply(self, actor=actor)

    def _counting_sqlmesh(self: TransformService, session: Any = None) -> ApplyResult:
        nonlocal sqlmesh_calls
        sqlmesh_calls += 1
        return original_sqlmesh(self, session)

    monkeypatch.setattr(TransformService, "apply", _counting_apply)
    monkeypatch.setattr(TransformService, "_apply_sqlmesh", _counting_sqlmesh)

    # SQLMesh's regular plan sees no model-file changes (the simulation
    # only tampered with the live view), so the plain apply re-promotes
    # nothing. The post-heal re-verify is expected to still see drift,
    # and the boot helper surfaces a clear "still outdated after a rebuild"
    # error. This is the safety net: detect, attempt, escalate.
    with pytest.raises(SchemaDriftError, match="still outdated after a rebuild"):
        rebuild_outdated_models()

    assert apply_calls == 1, (
        f"expected exactly one TransformService.apply() call, got {apply_calls}"
    )
    assert sqlmesh_calls == 1, (
        "self-heal must reach the real SQLMesh phase exactly once"
    )


@pytest.mark.integration
def test_open_rebuilds_a_profile_whose_models_changed_without_a_new_column(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The first open after a definition change rebuilds once; later ones don't."""
    import moneybin.database as db_module
    from moneybin.migrations import TRANSFORMS_COMPONENT, get_current_versions
    from moneybin.orchestration.model_rebuild import rebuild_outdated_models
    from moneybin.services.transform_service import ApplyResult, TransformService
    from moneybin.sqlmesh_registry import project_fingerprint

    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"
    db_path = tmp_path / "outdated.duckdb"
    mock_settings = MagicMock()
    mock_settings.database.path = db_path
    mock_settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: mock_settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: secret_store)

    with Database(db_path, secret_store=secret_store, read_only=False) as db:
        assert TransformService(db).apply().applied
        assert get_current_versions(db)[TRANSFORMS_COMPONENT] == project_fingerprint()
        db.execute(
            "UPDATE app.versions SET version = 'older' WHERE component = ?",
            [TRANSFORMS_COMPONENT],
        )

    applies = 0
    original = TransformService.apply

    def counting(self: TransformService, *, actor: str = "system") -> ApplyResult:
        nonlocal applies
        applies += 1
        return original(self, actor=actor)

    monkeypatch.setattr(TransformService, "apply", counting)
    for _ in range(2):
        # Each registration stands in for a new process.
        db_module.register_model_rebuild_hook(rebuild_outdated_models)
        with db_module.get_database(read_only=True) as db:
            versions = get_current_versions(db)
        assert versions[TRANSFORMS_COMPONENT] == project_fingerprint()
    db_module.register_model_rebuild_hook(None)
    assert applies == 1


@pytest.mark.integration
def test_open_after_v089_rebuilds_views_built_on_the_old_column(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """V089 leaves views that read the old raw column broken; the open repairs them."""
    import moneybin.database as db_module
    from moneybin.migrations import TRANSFORMS_COMPONENT
    from moneybin.orchestration.model_rebuild import rebuild_outdated_models
    from moneybin.services.transform_service import TransformService

    secret_store = MagicMock()
    secret_store.get_key.return_value = "integration-test-key-0123456789abcdef"
    db_path = tmp_path / "before_v089.duckdb"
    mock_settings = MagicMock()
    mock_settings.database.path = db_path
    mock_settings.database.no_auto_upgrade = False
    monkeypatch.setattr(db_module, "get_settings", lambda: mock_settings)
    monkeypatch.setattr(db_module, "SecretStore", lambda: secret_store)

    # The balances view as it was before V089, built over the old column name.
    old_project = tmp_path / "sqlmesh"
    shutil.copytree(db_module.SQLMESH_ROOT, old_project)
    model = old_project / "models/prep/stg_plaid__balances.sql"
    new_sql = model.read_text()
    old_sql = new_sql.replace(
        "  b.source_account_key,\n", "  b.account_id AS source_account_key,\n"
    ).replace(
        "b.source_origin, b.source_account_key)", "b.source_origin, b.account_id)"
    )
    assert old_sql.count("b.account_id") == 2
    model.write_text(old_sql)

    with Database(db_path, secret_store=secret_store, read_only=False) as db:
        db.execute(
            "ALTER TABLE raw.plaid_balances "
            "RENAME COLUMN source_account_key TO account_id"
        )
        db.execute(
            """
            INSERT INTO raw.plaid_balances (
                account_id, balance_date, current_balance, source_file,
                source_type, source_origin
            ) VALUES ('tok_9fK2', DATE '2026-01-31', 10, 'sync_1',
                      'plaid', 'item_1')
            """
        )
        db.execute(
            """
            INSERT INTO app.account_links (
                link_id, account_id, ref_kind, ref_value, source_type,
                source_origin, status, decided_by, decided_at
            ) VALUES ('link00000001', 'acct00000001', 'source_native', 'tok_9fK2',
                      'plaid', 'item_1', 'accepted', 'auto', CURRENT_TIMESTAMP)
            """
        )
        with monkeypatch.context() as old_code:
            old_code.setattr(db_module, "SQLMESH_ROOT", old_project)
            assert TransformService(db).apply().applied
        assert db.execute(
            "DELETE FROM app.schema_migrations WHERE version = 89 RETURNING version"
        ).fetchall() == [(89,)]
        db.execute(
            "UPDATE app.versions SET version = 'older' WHERE component = ?",
            [TRANSFORMS_COMPONENT],
        )

    staged = "SELECT account_id, source_account_key FROM prep.stg_plaid__balances"
    core_balances = "SELECT account_id FROM core.fct_balances"
    # A previous CLI invocation can repair the views before we see them broken.
    # Registration clears the checked paths, so isolate both pieces of state.
    monkeypatch.setattr(db_module, "_model_rebuild_hook", None)
    monkeypatch.setattr(db_module, "_model_check_done", set[Path]())
    with db_module.get_database(read_only=True) as db:
        for query in (staged, core_balances):
            with pytest.raises(duckdb.BinderException):
                db.execute(query)

    db_module.register_model_rebuild_hook(rebuild_outdated_models)
    with db_module.get_database(read_only=True) as db:
        rows = db.execute(staged).fetchall()
        db.execute(core_balances)
    assert rows == [("acct00000001", "tok_9fK2")]
