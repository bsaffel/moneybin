"""Tests for `categories mappings` CLI commands.

Mirrors test_merchants_links.py for the category-source-mapping curation
surface. CLI tests mock the service layer and test argument parsing, exit
codes, and output shape.
"""

from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

from typer.testing import CliRunner

from moneybin.cli.main import app
from moneybin.services.categorization.applier import SourceTermMapping

runner = CliRunner()


def _stored(
    category_id: str | None,
    *,
    source_type: str = "csv",
    source_origin: str = "chase_credit",
    category: str = "Groceries",
    subcategory: str | None = None,
    categorized: int = 0,
    withdrawn_ids: frozenset[str] = frozenset(),
) -> SourceTermMapping:
    """A term as the service reports storing it."""
    return SourceTermMapping(
        source_type=source_type,
        source_origin=source_origin,
        category=category,
        subcategory=subcategory,
        category_id=category_id,
        outcome="added",
        categorized=categorized,
        withdrawn_ids=withdrawn_ids,
    )


# ---------------------------------------------------------------------------
# mappings remove
# ---------------------------------------------------------------------------


class TestMappingsRemove:
    """Tests for `categories mappings remove`."""

    @patch("moneybin.cli.commands.categories.mappings.get_database")
    @patch("moneybin.services.categorization.CategorizationService.remove_source_term")
    def test_remove_calls_service_and_reports_removed(
        self, mock_remove: MagicMock, mock_get_db: MagicMock
    ) -> None:
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_remove.return_value = _stored(None, withdrawn_ids=frozenset({"t1", "t2"}))

        result = runner.invoke(
            app,
            [
                "categories",
                "mappings",
                "remove",
                "--namespace",
                "chase_credit",
                "--category",
                "Groceries",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0
        mock_remove.assert_called_once_with(
            source_type=None,
            source_origin="chase_credit",
            category="Groceries",
            subcategory=None,
            actor="cli",
        )
        parsed = json.loads(result.output)
        assert parsed["data"]["action"] == "removed"
        assert parsed["data"]["category_id"] is None
        assert parsed["data"]["recategorized"] == 2

    @patch("moneybin.cli.commands.categories.mappings.get_database")
    @patch("moneybin.services.categorization.CategorizationService.remove_source_term")
    def test_remove_text_receipt_names_the_term(
        self, mock_remove: MagicMock, mock_get_db: MagicMock
    ) -> None:
        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_remove.return_value = _stored(None)

        result = runner.invoke(
            app,
            [
                "categories",
                "mappings",
                "remove",
                "--namespace",
                "chase_credit",
                "--category",
                "Groceries",
            ],
        )

        assert result.exit_code == 0
        assert "Category mapping removed" in result.output
        assert "Groceries" in result.output

    @patch("moneybin.cli.commands.categories.mappings.get_database")
    @patch("moneybin.services.categorization.CategorizationService.remove_source_term")
    def test_remove_of_an_unmapped_term_exits_1_with_its_code(
        self, mock_remove: MagicMock, mock_get_db: MagicMock
    ) -> None:
        from moneybin import error_codes
        from moneybin.errors import UserError

        mock_get_db.return_value.__enter__.return_value = MagicMock()
        mock_remove.side_effect = UserError(
            "This term has no mapping to remove",
            code=error_codes.MUTATION_NOT_FOUND,
        )

        result = runner.invoke(
            app,
            [
                "categories",
                "mappings",
                "remove",
                "--namespace",
                "chase_credit",
                "--category",
                "Groceries",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 1
        assert json.loads(result.output)["error"]["code"] == "mutation_not_found"
