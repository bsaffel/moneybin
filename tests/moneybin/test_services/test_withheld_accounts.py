"""An unlinked account never leaks its source key, and says how to come back."""

from __future__ import annotations

import re
import shutil
from pathlib import Path
from unittest.mock import patch

import pytest
import sqlglot
from sqlglot import exp

from moneybin.adapters.refresh_adapters import refresh_envelope
from moneybin.cli.commands.system.doctor import (
    _recovery_command,  # pyright: ignore[reportPrivateUsage]  # the doctor's spelling must match the notice's
)
from moneybin.cli.utils import warn_withheld_accounts
from moneybin.config import get_settings
from moneybin.database import SQLMESH_ROOT, Database, sqlmesh_context
from moneybin.orchestration.refresh import expand_steps, refresh
from moneybin.privacy.sql_query import execute_sql_query
from moneybin.services.account_resolver import AccountResolver
from moneybin.services.doctor_service import DoctorService
from moneybin.services.import_service import ImportService
from moneybin.services.system_service import SystemService
from moneybin.services.withheld_accounts import (
    withheld_accounts,
    withheld_recovery_actions,
)
from moneybin.services.withheld_notice import Repair, WithheldAccounts

pytestmark = [pytest.mark.integration, pytest.mark.slow]

_FIXTURE = Path(__file__).parents[2] / "fixtures" / "ofx" / "sample_minimal.ofx"
_SURFACES = (
    "core.dim_accounts",
    "core.fct_transactions",
    "app.account_settings",
    "app.audit_log",
)


def _transform(db: Database) -> None:
    with sqlmesh_context(db) as ctx:
        ctx.plan(auto_apply=True, no_prompts=True)


def _import(db: Database, path: Path, *, force: bool = False) -> None:
    ImportService(db).import_file(
        path, refresh=False, force=force, auto_accept=True, interactive=False
    )


@pytest.fixture()
def failed_import(db: Database, tmp_path: Path) -> tuple[Path, str]:
    """An OFX file whose rows landed but whose accounts were never linked."""
    path = tmp_path / "statement.ofx"
    shutil.copy(_FIXTURE, path)
    with (
        patch.object(AccountResolver, "resolve", side_effect=RuntimeError("stopped")),
        pytest.raises(RuntimeError, match="stopped"),
    ):
        _import(db, path)
    row = db.execute("SELECT DISTINCT account_id FROM raw.ofx_accounts").fetchone()
    assert row is not None
    return path, str(row[0])


def test_unlinked_account_number_reaches_no_query_surface(
    db: Database, failed_import: tuple[Path, str]
) -> None:
    _, native_key = failed_import
    _transform(db)

    for surface in _SURFACES:
        result = execute_sql_query(db, f"SELECT * FROM {surface}", max_rows=1000)  # noqa: S608  # fixed test names
        assert native_key not in repr(result), surface
    assert db.execute("SELECT COUNT(*) FROM core.dim_accounts").fetchone() == (0,)
    assert db.execute("SELECT COUNT(*) FROM core.fct_transactions").fetchone() == (0,)


def test_published_repair_brings_the_account_back(
    db: Database, failed_import: tuple[Path, str]
) -> None:
    path, native_key = failed_import
    held = withheld_accounts(db)
    assert held.account_count == 1
    assert held.transaction_count > 0
    assert native_key not in " ".join(held.agent_hints)

    [action] = withheld_recovery_actions(held)
    assert action.arguments["paths"] == [str(path)]
    assert action.tool == "import_files"
    [target] = action.arguments["paths"]
    _import(db, Path(target), force=action.arguments["force"])
    _transform(db)

    assert not withheld_accounts(db)
    assert db.execute("SELECT COUNT(*) FROM core.dim_accounts").fetchone() == (1,)
    assert db.execute("SELECT COUNT(*) FROM core.fct_transactions").fetchone() == (
        held.transaction_count,
    )


def test_undoing_a_link_withholds_instead_of_leaking(
    db: Database, tmp_path: Path
) -> None:
    path = tmp_path / "statement.ofx"
    shutil.copy(_FIXTURE, path)
    _import(db, path)
    db.execute("DELETE FROM app.account_links")  # the row an undo of the insert removes
    _transform(db)

    assert withheld_accounts(db).account_count == 1
    assert db.execute("SELECT COUNT(*) FROM core.dim_accounts").fetchone() == (0,)


def test_deleted_source_file_is_named_with_a_way_forward(
    db: Database, failed_import: tuple[Path, str]
) -> None:
    path, _ = failed_import
    path.unlink()
    held = withheld_accounts(db)
    assert held.missing_files == (str(path),)
    assert "moneybin import files <path> --force" in held.summary
    assert held.repairs == ()


def test_file_the_inbox_archived_is_found_by_its_content(
    db: Database, tmp_path: Path
) -> None:
    """A same-named file with other content is another month, not the repair."""
    inbox = get_settings().profile_inbox_dir
    source = inbox / "inbox" / "statement.ofx"
    source.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy(_FIXTURE, source)
    with (
        patch.object(AccountResolver, "resolve", side_effect=RuntimeError("stopped")),
        pytest.raises(RuntimeError, match="stopped"),
    ):
        _import(db, source)
    other = inbox / "processed" / "2026-01" / "statement.ofx"
    other.parent.mkdir(parents=True, exist_ok=True)
    other.write_text("a different statement")
    moved = inbox / "failed" / "2026-02" / "statement-1.ofx"
    moved.parent.mkdir(parents=True, exist_ok=True)
    source.rename(moved)

    [repair] = withheld_accounts(db).repairs
    assert repair.arguments["paths"] == [str(moved)]


def test_every_surface_reports_the_repair(
    db: Database, failed_import: tuple[Path, str]
) -> None:
    path, native_key = failed_import
    result = refresh(db, steps=["transform"])
    assert result.error is None

    envelope = refresh_envelope(result, requested=expand_steps(["transform"]))
    status = SystemService(db).status()
    [check] = [
        i
        for i in DoctorService(db).run_all().invariants
        if i.name == "withheld_accounts"
    ]

    assert any("import_files(" in action for action in envelope.actions)
    assert any("Net worth" in action for action in envelope.actions)
    assert status.accounts_count == 0
    assert status.withheld.account_count == 1
    assert check.status == "warn"
    assert check.recovery_actions is not None
    assert check.recovery_actions[0].arguments["paths"] == [str(path)]
    assert native_key not in repr((envelope.actions, status, check))


def test_connected_sources_name_their_own_pull(db: Database) -> None:
    db.execute(
        """
        INSERT INTO raw.plaid_accounts
            (account_id, source_file, source_type, source_origin, extracted_at)
        VALUES ('synthetic-plaid', 'sync_1', 'plaid', 'item_1', CURRENT_TIMESTAMP)
        """
    )
    db.execute(
        """
        INSERT INTO raw.tabular_accounts
            (account_id, account_name, source_file, source_type, source_origin,
             import_id, extracted_at)
        VALUES ('synthetic-sheet', 'Sheet', 'gsheet://x', 'gsheet', 'conn_1',
                'imp_1', CURRENT_TIMESTAMP)
        """
    )
    held = withheld_accounts(db)
    assert [r.command for r in held.repairs] == [
        ("sync", "pull"),
        ("gsheet", "pull", "conn_1"),
    ]
    assert held.missing_files == ()


def test_doctor_and_notice_print_the_same_command(db: Database) -> None:
    held = WithheldAccounts(
        account_count=1,
        repairs=(
            Repair(
                "r",
                ("import", "files", "a.csv", "--force"),
                "import_files",
                {"paths": ["a.csv"], "force": True},
            ),
            Repair("r", ("sync", "pull"), "sync_pull"),
            Repair("r", ("gsheet", "pull", "c"), "gsheet_pull", {"connection_id": "c"}),
        ),
    )
    assert [_recovery_command(a) for a in withheld_recovery_actions(held)] == [
        r.command for r in held.repairs
    ]


def test_notice_keeps_a_long_digit_path_runnable(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The log formatter would mask these digits and break the command."""
    path = "/tmp/export 20260115123456.ofx"  # noqa: S108  # never opened
    warn_withheld_accounts(
        WithheldAccounts(
            account_count=1,
            repairs=(Repair("Again.", ("import", "files", path), "import_files"),),
        )
    )
    captured = capsys.readouterr()
    assert f"import files '{path}'" in captured.err
    assert captured.out == ""


# A manual entry stores the canonical id itself, so it has no source key to leak.
_MANUAL_MODELS = {"stg_manual__transactions", "stg_manual__investment_transactions"}


def _unlinked_account_projections(sql: str) -> list[str]:
    """The ``account_id`` projections that are not a bare account_links column."""
    body = re.sub(r"^.*?MODEL\s*\(.*?\);\s*", "", sql, count=1, flags=re.DOTALL)
    query = sqlglot.parse_one(body, dialect="duckdb")
    assert isinstance(query, exp.Query)
    selects = (
        [s for s in query.find_all(exp.Select) if s.parent_select is None]
        if isinstance(query, exp.SetOperation)
        else [query]
    )
    found: list[str] = []
    for select in selects:
        aliases = {
            table.alias_or_name
            for table in select.find_all(exp.Table)
            if table.name == "account_links" and table.parent_select is select
        }
        for projection in select.expressions:
            if projection.alias_or_name != "account_id":
                continue
            column = projection.unalias()
            if not isinstance(column, exp.Column) or column.table not in aliases:
                found.append(projection.sql("duckdb"))
    return found


def test_every_staging_model_takes_account_id_from_the_link() -> None:
    """A new source must not put its own account key in ``account_id``."""
    checked: set[str] = set()
    exempt: set[str] = set()
    for path in (SQLMESH_ROOT / "models" / "prep").glob("stg_*.sql"):
        sql = path.read_text()
        if path.stem in _MANUAL_MODELS:
            exempt.add(path.stem)
            continue
        assert _unlinked_account_projections(sql) == [], path.name
        if re.search(r"^  \w+\.account_id,", sql, flags=re.MULTILINE):
            checked.add(path.stem)
    assert exempt == _MANUAL_MODELS
    assert {"stg_ofx__accounts", "stg_tabular__transactions"} <= checked
    assert len(checked) >= 15  # 12 changed here, 3 SimpleFIN


@pytest.mark.parametrize(
    "projection",
    ["COALESCE(links.account_id, a.account_id) AS account_id", "a.account_id"],
)
def test_the_guard_catches_a_source_key(projection: str) -> None:
    sql = (SQLMESH_ROOT / "models" / "prep" / "stg_ofx__accounts.sql").read_text()
    assert sql.count("  links.account_id,") == 1
    broken = sql.replace("  links.account_id,", f"  {projection},")
    assert len(_unlinked_account_projections(broken)) == 1
