"""An import's options travel as one read-only value and print back losslessly."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import FrozenInstanceError, asdict, fields, replace
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import typer.main
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.services.import_confirmation import TabularReadOptions
from moneybin.services.import_request import ImportRequest, ProposalBindings
from moneybin.services.import_service import ImportResult
from tests.import_helpers import sent_options

_SHARED = ImportRequest(
    format_name="card_export",
    date_format="%Y%m%d",
    number_format="european",
    sheet="Transactions",
    delimiter=";",
    encoding="latin-1",
    no_row_limit=True,
    no_size_limit=True,
    institution="Example Bank",
    account_bindings={"settled key": "acct existing", "@1": "new"},
    account_metadata={"@1": {"account_name": "Owner's Card", "last_four": "1212"}},
    save_format=False,
)
_REQUESTS = {
    "accepted": replace(
        _SHARED, confirm=True, human_sign_confirmation=True, account="acct explicit"
    ),
    "mapped": replace(
        _SHARED,
        overrides={"description": "Merchant Name", "transaction_date": "Date"},
        sign="negative_is_income",
        new_account="Owner's Card",
    ),
}
# No flag or tool parameter offers these; each says who sets it instead.
_NOT_OFFERED = {
    "account_label": "the inbox names it from the file's folder",
    "omitted_fields": "answered in the interactive review",
}


@pytest.fixture()
def imported() -> Iterator[MagicMock]:
    result = ImportResult(file_path="x.csv", outcome="imported", file_type="tabular")
    with (
        patch("moneybin.database.get_database"),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=result,
        ) as import_file,
    ):
        yield import_file


@pytest.mark.parametrize("name", _REQUESTS)
def test_a_printed_command_asks_for_the_same_import(
    name: str, imported: MagicMock, tmp_path: Path
) -> None:
    """Running what MoneyBin prints builds the request it was printed from."""
    path = tmp_path / "card.csv"
    path.write_text("Date,Amount,Merchant Name\n2026-01-01,5.00,Coffee\n")
    request = _REQUESTS[name]

    args = request.confirm_command_args(str(path))
    assert args[:2] == ["import", "confirm"]
    result = CliRunner().invoke(app, args[1:])

    assert result.exit_code == 0, result.output
    sent = sent_options(imported.call_args)
    assert {f.name: sent[f.name] for f in fields(request)} == asdict(request)


def test_every_option_has_a_flag_on_import_confirm() -> None:
    """A printed command can only repeat an option ``import confirm`` accepts.

    The flag is still declared by the command, so this is what makes a forgotten
    one fail instead of going unnoticed.
    """
    group = typer.main.get_command(app)
    confirm: Any = vars(group)["commands"]["confirm"]
    offered = {param.name for param in confirm.params}
    spelled = {
        "overrides": "mapping",
        "account_bindings": "account_binding",
        "account_metadata": "account_meta",
        "confirm": "accept",
        "human_sign_confirmation": "confirm_sign",
    }
    names = {f.name for f in fields(ImportRequest)}

    missing = {name for name in names if spelled.get(name, name) not in offered}

    assert missing == set(_NOT_OFFERED)


def test_a_request_cannot_be_changed_in_place() -> None:
    request = ImportRequest()
    with pytest.raises(FrozenInstanceError):
        request.confirm = True  # type: ignore[misc]  # the refusal under test


def test_read_options_carry_only_what_shapes_the_read() -> None:
    options = _SHARED.read_options

    assert type(options) is TabularReadOptions
    for field in fields(TabularReadOptions):
        assert getattr(options, field.name) == getattr(_SHARED, field.name)


def test_a_source_key_is_left_out_of_a_files_command_and_counted() -> None:
    """These commands print where nothing masks them, so only refs may appear."""
    request = replace(_SHARED, account_metadata={"settled key": {"last_four": "1212"}})

    fragment = request.files_account_fragment()

    assert "@1=new" in fragment
    assert "settled key" not in fragment
    assert "re-supply your 2 source-key-keyed" in request.dropped_answers_note()
    assert ImportRequest().files_account_fragment() == ""
    assert ImportRequest().dropped_answers_note() == ""


def test_path_keyed_answers_print_by_their_refs() -> None:
    request = ImportRequest(account_bindings=ProposalBindings({"@0": "new"}))
    assert request.answer_args() == ["--account-binding", "@0=new"]
