"""Tests for TabularFormat model and YAML loading."""

from pathlib import Path

import pytest

from moneybin.database import Database
from moneybin.extractors.tabular.formats import TabularFormat


class TestTabularFormatModel:
    """Tests for the TabularFormat Pydantic model."""

    def test_minimal_valid_format(self) -> None:
        fmt = TabularFormat(
            name="test_bank",
            institution_name="Test Bank",
            header_signature=["Date", "Amount", "Description"],
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Description",
            },
            sign_convention="negative_is_expense",
            date_format="%m/%d/%Y",
        )
        assert fmt.name == "test_bank"
        assert fmt.multi_account is False
        assert fmt.number_format == "us"

    def test_split_debit_credit_requires_both_columns(self) -> None:
        fmt = TabularFormat(
            name="test_split",
            institution_name="Test",
            header_signature=["Date", "Debit", "Credit", "Desc"],
            field_mapping={
                "transaction_date": "Date",
                "debit_amount": "Debit",
                "credit_amount": "Credit",
                "description": "Desc",
            },
            sign_convention="split_debit_credit",
            date_format="%m/%d/%Y",
        )
        assert fmt.sign_convention == "split_debit_credit"

    def test_invalid_sign_convention_rejected(self) -> None:
        with pytest.raises(ValueError, match="sign_convention"):
            TabularFormat(
                name="bad",
                institution_name="Bad",
                header_signature=["Date"],
                field_mapping={"transaction_date": "Date"},
                sign_convention="invalid",  # type: ignore[arg-type]  # testing validation of invalid input
                date_format="%Y",
            )

    def test_invalid_number_format_rejected(self) -> None:
        with pytest.raises(ValueError, match="number_format"):
            TabularFormat(
                name="bad",
                institution_name="Bad",
                header_signature=["Date"],
                field_mapping={"transaction_date": "Date"},
                sign_convention="negative_is_expense",
                date_format="%Y",
                number_format="invalid",  # type: ignore[arg-type]  # testing validation of invalid input
            )

    def test_header_signature_match_subset(self) -> None:
        fmt = TabularFormat(
            name="test",
            institution_name="Test",
            header_signature=["Date", "Amount"],
            field_mapping={"transaction_date": "Date", "amount": "Amount"},
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
        )
        file_headers = ["Date", "Amount", "Description", "Category"]
        assert fmt.matches_headers(file_headers)

    def test_header_signature_no_match(self) -> None:
        fmt = TabularFormat(
            name="test",
            institution_name="Test",
            header_signature=["Date", "Amount", "Payee"],
            field_mapping={},
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
        )
        file_headers = ["Date", "Amount", "Description"]
        assert not fmt.matches_headers(file_headers)

    def test_header_match_case_insensitive(self) -> None:
        fmt = TabularFormat(
            name="test",
            institution_name="Test",
            header_signature=["Transaction Date", "Amount"],
            field_mapping={},
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
        )
        file_headers = ["TRANSACTION DATE", "AMOUNT", "DESC"]
        assert fmt.matches_headers(file_headers)

    def test_to_yaml_roundtrip(self, tmp_path: Path) -> None:
        fmt = TabularFormat(
            name="roundtrip_test",
            institution_name="Test",
            header_signature=["Date", "Amount"],
            field_mapping={"transaction_date": "Date", "amount": "Amount"},
            sign_convention="negative_is_expense",
            date_format="%Y-%m-%d",
            number_format="european",
            skip_trailing_patterns=["^Total"],
        )
        yaml_path = tmp_path / "roundtrip_test.yaml"
        fmt.to_yaml(yaml_path)

        loaded = TabularFormat.from_yaml(yaml_path)
        assert loaded.name == fmt.name
        assert loaded.number_format == "european"
        assert loaded.skip_trailing_patterns == ["^Total"]


class TestFormatDBOperations:
    """Tests for DB persistence functions."""

    def test_save_format_to_db(self, db: Database) -> None:
        # Real-DB round-trip: save_format_to_db now delegates to
        # TabularFormatsRepo (audited write), so assert the row reads back rather
        # than mocking db.execute. Repo-level audit/rollback is covered in
        # tests/moneybin/test_repositories/test_tabular_formats_repo.py.
        from moneybin.extractors.tabular.formats import (
            load_formats_from_db,
            save_format_to_db,
        )

        fmt = TabularFormat(
            name="test_bank",
            institution_name="Test Bank",
            header_signature=["Date", "Amount"],
            field_mapping={"transaction_date": "Date", "amount": "Amount"},
            sign_convention="negative_is_expense",
            date_format="%m/%d/%Y",
        )
        save_format_to_db(db, fmt, actor="cli")
        loaded = load_formats_from_db(db)
        assert "test_bank" in loaded
        assert loaded["test_bank"].institution_name == "Test Bank"

    def test_load_formats_from_db(self) -> None:
        from unittest.mock import MagicMock

        from moneybin.extractors.tabular.formats import load_formats_from_db

        mock_db = MagicMock()
        mock_db.execute.return_value.fetchall.return_value = []
        formats = load_formats_from_db(mock_db)
        assert isinstance(formats, dict)
        assert len(formats) == 0

    def test_malformed_format_log_omits_row_values(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        import logging
        from unittest.mock import MagicMock

        from moneybin.extractors.tabular.formats import load_formats_from_db

        # header_signature is a string, not a list, so validation quotes it.
        row = ("broken", "Test Bank", "csv", ",", "utf-8", 0, None)
        row += ('"SYNTHETIC CAFE ZQ7"', "{}", "negative_is_expense", "%m/%d/%Y")
        row += ("us", None, False, "detected", 0, None)
        mock_db = MagicMock()
        mock_db.execute.return_value.fetchall.return_value = [row]

        with caplog.at_level(logging.DEBUG):
            assert load_formats_from_db(mock_db) == {}

        assert "SYNTHETIC CAFE" not in caplog.text
        assert "Traceback" not in caplog.text
        assert "ValidationError" in caplog.text

    def test_delete_format_from_db(self, db: Database) -> None:
        from moneybin.extractors.tabular.formats import (
            delete_format_from_db,
            save_format_to_db,
        )

        fmt = TabularFormat(
            name="test_bank",
            institution_name="Test Bank",
            header_signature=["Date", "Amount"],
            field_mapping={"transaction_date": "Date", "amount": "Amount"},
            sign_convention="negative_is_expense",
            date_format="%m/%d/%Y",
        )
        save_format_to_db(db, fmt, actor="cli")
        assert delete_format_from_db(db, "test_bank", actor="cli") is True

    def test_delete_nonexistent_format(self, db: Database) -> None:
        from moneybin.extractors.tabular.formats import delete_format_from_db

        assert delete_format_from_db(db, "nonexistent", actor="cli") is False

    def test_user_format_overrides_builtin(self) -> None:
        from moneybin.extractors.tabular.formats import (
            load_builtin_formats,
            merge_formats,
        )

        builtins = load_builtin_formats()
        # Override the real "tiller" builtin with a custom version — institution_name
        # differs from the builtin ("Tiller") to confirm the user value wins.
        user = {
            "tiller": TabularFormat(
                name="tiller",
                institution_name="Tiller (custom)",
                header_signature=["Custom Date", "Custom Amount"],
                field_mapping={
                    "transaction_date": "Custom Date",
                    "amount": "Custom Amount",
                },
                sign_convention="negative_is_expense",
                date_format="%Y-%m-%d",
            )
        }
        merged = merge_formats(builtins, user)
        assert merged["tiller"].institution_name == "Tiller (custom)"
