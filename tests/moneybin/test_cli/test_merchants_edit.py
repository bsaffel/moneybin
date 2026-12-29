"""`moneybin merchants set` and `merchants delete` against a real database."""

from __future__ import annotations

import json
from collections.abc import Generator
from contextlib import nullcontext
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.testing import CliRunner, Result

from moneybin import error_codes
from moneybin.cli.main import app
from moneybin.database import Database
from moneybin.repositories.merchant_links_repo import MerchantLinksRepo
from moneybin.services.categorization import CategorizationService
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import add_user_categories

pytestmark = pytest.mark.usefixtures("wide_terminal")

_FIELDS = "raw_pattern, match_type, canonical_name, category, subcategory"


@pytest.fixture
def merchants_db(db: Database) -> Generator[Database]:
    """One connection behind both the reads and the writes of a command."""
    add_user_categories(db, "Food", ("Food", "Coffee"), "Travel")
    with patch(
        "moneybin.cli.commands.merchants.get_database",
        return_value=nullcontext(db),
    ):
        yield db


def _merchant(db: Database, *, learned: bool = False) -> str:
    return CategorizationService(db).create_merchant(
        None if learned else "COFEE",
        "Coffee Shop",
        match_type="oneOf" if learned else "contains",
        category="Food",
        subcategory="Coffee",
        exemplars=["COFFEE 1"] if learned else None,
    )


def _stored(db: Database, merchant_id: str) -> tuple[Any, ...] | None:
    return db.execute(
        f"SELECT {_FIELDS} FROM core.dim_merchants WHERE merchant_id = ?",  # noqa: S608  # fixed column list
        [merchant_id],
    ).fetchone()


def _run(*args: str, **kwargs: Any) -> Result:
    return CliRunner().invoke(app, ["merchants", *args], **kwargs)


def _undo(db: Database, envelope: dict[str, Any]) -> None:
    (hint,) = envelope["actions"]
    assert hint.startswith("Undo with: moneybin system audit undo ")
    UndoService(db).undo(hint.rsplit(" ", 1)[1], actor="cli")


@pytest.mark.parametrize(
    ("flags", "expected"),
    [
        (
            ("--pattern", "COFFEE"),
            ("COFFEE", "contains", "Coffee Shop", "Food", "Coffee"),
        ),
        (
            ("--canonical-name", "Cafe"),
            ("COFEE", "contains", "Cafe", "Food", "Coffee"),
        ),
        (
            ("--match-type", "exact"),
            ("COFEE", "exact", "Coffee Shop", "Food", "Coffee"),
        ),
        (
            ("--default-category", "travel"),
            ("COFEE", "contains", "Coffee Shop", "Travel", None),
        ),
        (
            ("--clear-default-category",),
            ("COFEE", "contains", "Coffee Shop", None, None),
        ),
    ],
)
def test_set_changes_only_the_given_fields_and_can_be_undone(
    merchants_db: Database, flags: tuple[str, ...], expected: tuple[Any, ...]
) -> None:
    merchant_id = _merchant(merchants_db)
    before = _stored(merchants_db, merchant_id)

    result = _run("set", merchant_id, *flags, "--output", "json")

    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"] == {"merchant_id": merchant_id, "action": "updated"}
    assert _stored(merchants_db, merchant_id) == expected
    _undo(merchants_db, envelope)
    assert _stored(merchants_db, merchant_id) == before


def test_set_receipt_shows_the_stored_mapping(
    merchants_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir", lambda: tmp_path
    )
    merchant_id = _merchant(merchants_db)

    result = _run("set", merchant_id, "--pattern", "COFFEE")

    assert result.exit_code == 0, result.output
    text = " ".join(result.stdout.split())
    assert "Merchant mapping updated" in text
    assert "Pattern: COFFEE" in text
    assert "Default category: Food / Coffee" in text
    assert "moneybin system audit undo" in text
    (event,) = (tmp_path / "privacy.log.jsonl").read_text().splitlines()
    assert json.loads(event)["actor"] == "cli.merchants_set"


def test_undo_command_names_the_selected_profile(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)

    result = CliRunner().invoke(
        app,
        ["--profile", "other", "merchants", "delete", merchant_id]
        + ["--yes", "--output", "json"],
    )

    assert result.exit_code == 0, result.output
    (hint,) = json.loads(result.stdout)["actions"]
    assert hint.startswith("Undo with: moneybin --profile other system audit undo ")


def test_set_to_the_stored_value_writes_nothing(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)

    result = _run("set", merchant_id, "--pattern", "COFEE", "--output", "json")

    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"]["action"] == "unchanged"
    assert envelope["actions"] == []


def test_set_keeps_a_category_that_is_now_inactive(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)
    merchants_db.execute("UPDATE app.user_categories SET is_active = FALSE")

    renamed = _run("set", merchant_id, "--canonical-name", "Cafe")
    moved = _run("set", merchant_id, "--default-category", "Travel", "--output", "json")

    assert renamed.exit_code == 0, renamed.output
    assert moved.exit_code == 1
    assert (
        json.loads(moved.stdout)["error"]["code"]
        == error_codes.TAXONOMY_CATEGORY_REFERENCE_NOT_FOUND
    )
    assert _stored(merchants_db, merchant_id) == (
        "COFEE",
        "contains",
        "Cafe",
        "Food",
        "Coffee",
    )


def test_a_learned_mapping_changes_its_name_but_not_how_it_matches(
    merchants_db: Database,
) -> None:
    merchant_id = _merchant(merchants_db, learned=True)

    renamed = _run("set", merchant_id, "--canonical-name", "Cafe")
    refused = _run("set", merchant_id, "--pattern", "COFFEE", "--output", "json")

    assert renamed.exit_code == 0, renamed.output
    assert refused.exit_code == 1
    assert "examples MoneyBin learned" in json.loads(refused.stdout)["error"]["message"]
    assert merchants_db.execute(
        "SELECT canonical_name, match_type, exemplars FROM app.user_merchants"
    ).fetchall() == [("Cafe", "oneOf", ["COFFEE 1"])]


@pytest.mark.parametrize(
    "flags",
    [(), ("--clear-default-category", "--default-category", "Food")],
)
def test_set_refuses_flags_that_say_nothing_or_disagree(
    merchants_db: Database, flags: tuple[str, ...]
) -> None:
    assert _run("set", _merchant(merchants_db), *flags).exit_code == 2


def test_set_refuses_blank_text(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)
    before = _stored(merchants_db, merchant_id)

    assert _run("set", merchant_id, "--pattern", " ").exit_code == 1
    assert _stored(merchants_db, merchant_id) == before


def test_delete_can_be_undone(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)
    before = _stored(merchants_db, merchant_id)

    result = _run("delete", merchant_id, "--yes", "--output", "json")

    assert result.exit_code == 0, result.output
    envelope = json.loads(result.stdout)
    assert envelope["data"] == {"merchant_id": merchant_id, "action": "deleted"}
    assert _stored(merchants_db, merchant_id) is None
    _undo(merchants_db, envelope)
    assert _stored(merchants_db, merchant_id) == before


def test_delete_reverses_the_provider_link_and_undo_restores_it(
    merchants_db: Database,
) -> None:
    merchant_id = _merchant(merchants_db)
    links = MerchantLinksRepo(merchants_db)
    links.insert(
        link_id="link1",
        merchant_id=merchant_id,
        ref_kind="merchant_entity_id",
        ref_value="entity1",
        source_type="plaid",
        decided_by="auto",
        actor="test",
    )

    result = _run("delete", merchant_id, "--yes", "--output", "json")

    assert result.exit_code == 0, result.output
    assert links.lookup("plaid", "entity1") is None
    _undo(merchants_db, json.loads(result.stdout))
    assert links.lookup("plaid", "entity1") == merchant_id


@pytest.mark.parametrize(("answer", "kept"), [("n\n", True), ("y\n", False)])
def test_delete_asks_first(merchants_db: Database, answer: str, kept: bool) -> None:
    merchant_id = _merchant(merchants_db)
    policy = MagicMock(interactive=True)

    with (
        patch("moneybin.cli.commands.merchants.get_terminal_policy", lambda: policy),
        patch("moneybin.cli.commands.merchants.emit_human_result"),
    ):
        result = _run("delete", merchant_id, input=answer)

    assert result.exit_code == 0, result.output
    assert "Delete the mapping from 'COFEE' to 'Coffee Shop'?" in result.output
    assert (_stored(merchants_db, merchant_id) is not None) is kept


def test_delete_without_a_terminal_needs_yes(merchants_db: Database) -> None:
    merchant_id = _merchant(merchants_db)

    result = _run("delete", merchant_id, "--output", "json")

    assert result.exit_code == 2
    assert (
        json.loads(result.stdout)["error"]["code"]
        == error_codes.MUTATION_CONFIRMATION_REQUIRED
    )
    assert _stored(merchants_db, merchant_id) is not None


@pytest.mark.parametrize(
    "args",
    [("set", "missing", "--pattern", "X"), ("delete", "missing", "--yes")],
)
def test_an_unknown_mapping_is_refused(
    merchants_db: Database, args: tuple[str, ...]
) -> None:
    result = _run(*args, "--output", "json")

    assert result.exit_code == 1
    assert json.loads(result.stdout)["error"]["code"] == error_codes.MUTATION_NOT_FOUND
