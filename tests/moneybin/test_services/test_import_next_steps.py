"""What each surface tells a person or agent to do about a stopped import."""

from __future__ import annotations

import shlex
from pathlib import Path
from typing import Any

import pytest
import typer.main

from moneybin.cli.main import app
from moneybin.services.import_confirmation import ConfirmationRequired
from moneybin.services.import_next_steps import (
    ImportSurface,
    import_next_steps,
    resume_steps,
)
from moneybin.services.import_request import ImportRequest
from tests.moneybin.import_stops import account_proposal, import_stop

_FILE = "/bank/my file.csv"
_CONFIRM = "`moneybin import confirm '/bank/my file.csv'"
_PREVIEW = "`moneybin import preview '/bank/my file.csv'`"
_LOOK = f"To see the columns and rows: {_PREVIEW}"
_STAGE = f"import_preview(file_path={_FILE!r}), then import_confirm(preview_id=...)"

_ACCOUNT = "Say which account each one is: an existing account, or 'new'"
_ACCOUNT_COMMAND = (
    f"{_ACCOUNT}: {_CONFIRM} --accept --account-binding '@0=<account|new>' "
    "--account-meta '@0:account_name=Everyday Checking'`"
)
_ACCOUNT_AGENT_COMMAND = _ACCOUNT_COMMAND.replace(
    "Everyday Checking", "<suggested_name>"
)
_ACCOUNT_CALL = (
    f"{_ACCOUNT}. For 'new', show the person its suggested_name and add "
    "account_metadata={'@0': {'account_name': ...}}: "
    "import_confirm(preview_id='pv1', account_bindings={'@0': '<account|new>'})"
)
_FOLDER = (
    "Or move the file into inbox/<account>/ and sync again, and the folder names "
    "the account."
)
_CARD = "If it is a credit card, record charges as expenses and payments as credits"
_NOT_CARD = "If it is not a credit card, record amounts exactly as printed"
_AS_PRINTED = f"{_NOT_CARD}: {_CONFIRM} --accept --sign negative_is_expense`"
_HEADER_BAD = (
    "If that row is a real transaction, correct the file first, because the import "
    "would skip it."
)
_DATE_COLUMN = (
    "No date could be read. If the wrong column is mapped, name the one that holds "
    "the dates"
)
_ACCEPT = f"Accept the proposed columns: {_CONFIRM} --accept`"
_CORRECT = f"Correct a column: {_CONFIRM} --mapping '<field>=<source_column>'`"
_CORRECT_CALL = (
    f"Correct a column: import_preview(file_path={_FILE!r}, "
    "mapping={'<field>': '<source_column>'})"
)


def _people(*lines: str) -> dict[str, list[str]]:
    return {"cli": [*lines], "inbox": [*lines]}


_STEPS: list[tuple[str, ConfirmationRequired, dict[str, list[str]]]] = [
    (
        "columns",
        import_stop("unknown_layout"),
        {
            **_people(_ACCEPT, _CORRECT, _LOOK),
            "mcp": [f"Review the proposed columns: {_STAGE}"],
            "mcp staged": [_CORRECT_CALL],
        },
    ),
    (
        "columns, low confidence",
        import_stop("unknown_layout", tier="low"),
        _people(_CORRECT, _LOOK),
    ),
    (
        "columns, field missing",
        import_stop("unknown_layout", missing=("amount",)),
        _people(_CORRECT, _LOOK),
    ),
    (
        "refused mapping",
        import_stop("validation_failure"),
        {**_people(_CORRECT, _LOOK), "mcp staged": [_CORRECT_CALL]},
    ),
    (
        "unreadable date",
        import_stop("unreadable_date"),
        {
            **_people(
                f"{_DATE_COLUMN}: {_CONFIRM} "
                "--mapping 'transaction_date=<source_column>'`",
                "If the column is right, name its date format: "
                f"{_CONFIRM} --accept --date-format '<strptime>'`",
                _LOOK,
            ),
            "mcp": [
                f"{_DATE_COLUMN}: import_preview(file_path={_FILE!r}, "
                "mapping={'transaction_date': '<source_column>'})",
                "If the column is right, name its date format, which only a terminal "
                f"can do: {_CONFIRM} --accept --date-format '<strptime>'`",
            ],
        },
    ),
    (
        "row above the header",
        import_stop("header_position_ambiguous", tier="low"),
        {
            **_people(
                "If the row above the header is a balance summary, accept the "
                f"detected header: {_CONFIRM} --accept`",
                _HEADER_BAD,
                _LOOK,
            ),
            "mcp staged": [
                "If the row above the header is a balance summary (see "
                "data.header_position_ambiguous_rows), accept the detected header: "
                "import_confirm(preview_id='pv1')",
                _HEADER_BAD,
            ],
        },
    ),
    (
        "account, spreadsheet",
        import_stop("account_confirmation"),
        {
            "cli": [_ACCOUNT_COMMAND, _LOOK],
            "inbox": [_ACCOUNT_COMMAND, _FOLDER, _LOOK],
            "mcp": [_ACCOUNT_AGENT_COMMAND, _FOLDER],
            "mcp staged": [_ACCOUNT_CALL],
        },
    ),
    *(
        (
            f"account, {channel}",
            import_stop("account_confirmation", channel=channel),
            {
                **_people(_ACCOUNT_COMMAND),
                "mcp": [_ACCOUNT_AGENT_COMMAND],
                "mcp staged": [_ACCOUNT_CALL],
            },
        )
        for channel in ("ofx", "pdf")
    ),
    (
        "sign, spreadsheet",
        import_stop("sign_convention"),
        {
            **_people(f"{_CARD}: {_CONFIRM} --accept --confirm-sign`", _AS_PRINTED),
            "mcp": [
                f"Show the person sign_evidence and let them decide, never you: {_STAGE}",
                f"In a terminal: {_CARD}: {_CONFIRM} --accept --confirm-sign`",
                f"In a terminal: {_AS_PRINTED}",
            ],
        },
    ),
    (
        "sign, PDF",
        import_stop("sign_convention", channel="pdf"),
        {
            **_people(
                f"{_CARD}: {_CONFIRM} --accept --sign negative_is_income`", _AS_PRINTED
            ),
            "mcp staged": [
                "Show the person sign_sample_rows and let them decide, never you: "
                "import_confirm(preview_id='pv1')",
                f"In a terminal: {_CARD}: {_CONFIRM} --accept --sign negative_is_income`",
                f"In a terminal: {_AS_PRINTED}",
            ],
        },
    ),
    (
        "sign flipped back, PDF",
        import_stop(
            "sign_convention",
            channel="pdf",
            sign="negative_is_expense",
            prior_sign="negative_is_income",
        ),
        _people(
            "Accept the change (records amounts exactly as printed): "
            f"{_CONFIRM} --accept --sign negative_is_expense`",
            "Keep the previous convention (records charges as expenses and payments "
            f"as credits): {_CONFIRM} --accept --sign negative_is_income`",
        ),
    ),
    (
        "PDF nothing could read",
        import_stop("ai_assistance_required", channel="pdf"),
        {
            **_people(
                "To see what MoneyBin could read, and choose whether an AI may help: "
                f"{_PREVIEW}"
            ),
            "mcp": [],  # its consent request names the next call
        },
    ),
]


def _lines(
    stop: ConfirmationRequired,
    surface: ImportSurface = "cli",
    request: ImportRequest | None = None,
    **kwargs: Any,
) -> list[str]:
    steps = import_next_steps(
        stop, _FILE, request or ImportRequest(), surface=surface, **kwargs
    )
    return [step.line() for step in steps]


@pytest.mark.parametrize(
    ("stop", "surface", "expected"),
    [
        pytest.param(stop, surface, lines, id=f"{name}-{surface}")
        for name, stop, by_surface in _STEPS
        for surface, lines in by_surface.items()
    ],
)
def test_every_question_names_its_answers(
    stop: ConfirmationRequired, surface: str, expected: list[str]
) -> None:
    where, _, staged = surface.partition(" ")
    preview_id = "pv1" if staged else None

    assert _lines(stop, where, preview_id=preview_id) == expected  # type: ignore[arg-type]  # split from the table's key


@pytest.mark.parametrize(
    "stop", [pytest.param(stop, id=name) for name, stop, _ in _STEPS]
)
def test_every_command_parses(stop: ConfirmationRequired, tmp_path: Path) -> None:
    """The CLI's own parser accepts each command, with every option repeated."""
    file = tmp_path / "it's a file.csv"
    file.write_text("")
    request = ImportRequest(
        sheet="My Sheet",
        delimiter=";",
        force=True,
        omitted_fields=frozenset({"status"}),
    )
    root: Any = typer.main.get_command(app)

    for step in import_next_steps(stop, str(file), request, surface="inbox"):
        if not step.argv:
            continue
        command = step.line().partition(": `")[2].rstrip("`")
        args = shlex.split(command)[1:]
        assert args == [*step.argv]
        context = root.make_context("moneybin", args[:0], resilient_parsing=True)
        for name in args[:2]:
            command_object = context.command.get_command(context, name)
            assert command_object is not None
            rest = args[2:] if name == args[1] else []
            context = command_object.make_context(
                name, rest, parent=context, resilient_parsing=not rest
            )
        assert context.params["sheet"] == "My Sheet"


def test_a_command_repeats_the_answers_already_given() -> None:
    request = ImportRequest(
        overrides={"description": "Memo"},
        save_format=False,
        sheet="Card",
        account="Joint",
        human_sign_confirmation=True,
        account_metadata={"minted": {"last_four": "1212"}},
        new_account="Travel",
    )
    stop = import_stop(
        "account_confirmation",
        proposals=[account_proposal("@2")],
        ratified={"@0": "Joint", "@1": "new"},
    )

    assert _lines(stop, request=request)[0] == (
        f"{_ACCOUNT}: {_CONFIRM} --confirm-sign --sheet Card --account Joint "
        "--new-account Travel --mapping description=Memo --account-binding @0=Joint "
        "--account-binding @1=new --account-binding '@2=<account|new>' "
        "--account-meta minted:last_four=1212 --no-save-format`"
    )


def test_an_account_number_given_as_a_key_is_never_printed() -> None:
    """These lines sit where nothing masks them, so the caller is told instead."""
    request = ImportRequest(
        account_bindings={"000123456789": "new", "@1": "Joint"},
        account_metadata={"000123456789": {"account_name": "Card"}},
    )

    lines = _lines(import_stop("sign_convention", channel="pdf"), request=request)

    assert not any("000123456789" in line for line in lines)
    assert "--account-binding @1=Joint" in lines[0]
    assert lines[-1] == (
        "Add your 2 account answer(s) again as @N refs, because the keys you gave "
        "can hold account numbers and are left out above."
    )


def test_a_bridge_answer_keeps_its_response_file() -> None:
    lines = _lines(
        import_stop("account_confirmation", channel="pdf"),
        bridge_response=Path("/bank/answer.json"),
    )

    assert "--bridge-response /bank/answer.json --confirm " in lines[0]
    assert "--accept" not in lines[0]


def test_a_failed_date_format_is_not_suggested_again() -> None:
    lines = _lines(
        import_stop("unreadable_date"), request=ImportRequest(date_format="%Y")
    )

    assert "%Y" not in lines[1]


def test_resuming_never_prints_an_account_number_given_as_a_key() -> None:
    request = ImportRequest(
        confirm=True,
        institution="Example Bank",
        account_bindings={"@0": "Joint", "@1": "new"},
        account_metadata={"000123456789": {"currency_code": "USD"}},
    )
    stop = import_stop(
        "account_confirmation", channel="ofx", proposals=[account_proposal("@1")]
    )

    assert [step.line() for step in resume_steps(_FILE, request, stop)] == [
        "To pick up where you stopped, with every answer you gave: "
        f"{_CONFIRM} --accept --institution 'Example Bank' "
        "--account-binding @0=Joint --account-binding @1=new "
        "--account-meta '@1:account_name=Everyday Checking'`",
        "Add your 1 account answer(s) again as @N refs, because the keys you gave "
        "can hold account numbers and are left out above.",
    ]
