"""A mistyped date or amount reads the same from every command.

Each command names the argument and the expected form, exits 2, and under
``--output json`` puts one valid error envelope on stdout.
"""

from __future__ import annotations

import ast
import json
import re
from collections.abc import Iterator
from pathlib import Path

import pytest
from typer.core import TyperArgument, TyperCommand, TyperGroup, TyperOption
from typer.main import get_command
from typer.testing import CliRunner

from moneybin.cli.main import app

DATE = "must be an ISO date (YYYY-MM-DD)"
NUMBER = "must be a decimal number"
TIMESTAMP = "must be an ISO date or timestamp (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS)"

# (command path, argv after it, argument named in the message, expected form)
CASES: list[tuple[str, list[str], str, str]] = [
    ("accounts balance show", ["--as-of", "junk"], "--as-of", DATE),
    ("accounts balance history", ["--account", "A", "--from", "junk"], "--from", DATE),
    ("accounts balance history", ["--account", "A", "--to", "junk"], "--to", DATE),
    ("accounts balance assert", ["A", "junk", "1"], "ASSERTION_DATE", DATE),
    ("accounts balance assert", ["A", "2026-01-01", "junk"], "AMOUNT", NUMBER),
    ("accounts balance assertion-delete", ["A", "junk"], "ASSERTION_DATE", DATE),
    ("accounts balance reconcile", ["--threshold", "junk"], "--threshold", NUMBER),
    ("accounts set", ["A", "--credit-limit", "junk"], "--credit-limit", NUMBER),
    (
        "transactions categorize pending",
        ["--min-amount", "junk"],
        "--min-amount",
        NUMBER,
    ),
    (
        "transactions categorize assist",
        ["--date-range", "junk,2026-01-01"],
        "--date-range",
        DATE,
    ),
    (
        "transactions categorize assist",
        ["--date-range", "2026-01-01,junk"],
        "--date-range",
        DATE,
    ),
    *(
        (
            "transactions categorize rules create",
            ["R", "--pattern", "ACME", "--category", "Food", option, "junk"],
            option,
            NUMBER,
        )
        for option in ("--min-amount", "--max-amount")
    ),
    ("transactions list", ["--from", "junk"], "--from", DATE),
    ("transactions list", ["--to", "junk"], "--to", DATE),
    ("transactions list", ["--amount-min", "junk"], "--amount-min", NUMBER),
    ("transactions list", ["--amount-max", "junk"], "--amount-max", NUMBER),
    ("transactions create", ["junk", "Coffee", "--account", "A"], "AMOUNT", NUMBER),
    (
        "transactions create",
        ["1", "Coffee", "--account", "A", "--date", "junk"],
        "--date",
        DATE,
    ),
    ("transactions splits add", ["T1", "junk"], "AMOUNT", NUMBER),
    *(
        (
            "investments add",
            [
                *("--account", "A", "--type", "buy", "--date", "2026-01-01"),
                *(option, "junk"),
            ],
            option,
            expected,
        )
        for option, expected in (
            ("--date", DATE),
            ("--quantity", NUMBER),
            ("--price", NUMBER),
            ("--amount", NUMBER),
            ("--fees", NUMBER),
            ("--acquired", DATE),
            ("--basis", NUMBER),
        )
    ),
    *(
        (f"investments {command}", [option, "junk"], option, DATE)
        for command in ("list", "gains")
        for option in ("--from", "--to")
    ),
    ("investments lots select", ["T1", "--lot", "L1:junk"], "--lot", NUMBER),
    ("investments prices pull", ["--since", "junk"], "--since", DATE),
    ("investments prices list", ["S", "--since", "junk"], "--since", DATE),
    ("investments prices set", ["S", "junk", "1"], "PRICE_DATE", DATE),
    ("investments prices set", ["S", "2026-01-01", "junk"], "PRICE", NUMBER),
    ("investments prices delete", ["S", "junk"], "PRICE_DATE", DATE),
    ("fx rate", ["USD", "EUR", "junk"], "RATE_DATE", DATE),
    ("fx list", ["USD", "EUR", "--since", "junk"], "--since", DATE),
    ("fx set", ["USD", "EUR", "junk", "1"], "RATE_DATE", DATE),
    ("fx set", ["USD", "EUR", "2026-01-01", "junk"], "RATE", NUMBER),
    ("fx delete", ["USD", "EUR", "junk"], "RATE_DATE", DATE),
    ("sync pull", ["--history-start", "junk"], "--history-start", DATE),
    ("transform audit", ["--start", "junk", "--end", "2026-01-01"], "--start", DATE),
    ("transform audit", ["--start", "2026-01-01", "--end", "junk"], "--end", DATE),
    ("transform restate", ["--model", "m", "--start", "junk"], "--start", DATE),
    (
        "transform restate",
        ["--model", "m", "--start", "2026-01-01", "--end", "junk"],
        "--end",
        DATE,
    ),
    ("system audit list", ["--from", "junk"], "--from", TIMESTAMP),
    ("system audit list", ["--to", "junk"], "--to", TIMESTAMP),
    ("system audit history", ["--since", "junk"], "--since", TIMESTAMP),
]

# Read with their own forms and messages: a report validates its declared
# parameters, `logs` and `stats` take windows such as 7d, and `budget` is a stub.
OWN_PARSING = ("reports", "logs", "stats", "budget")

_NAMES_A_DATE_OR_AMOUNT = re.compile(
    r"YYYY-MM-DD|ISO date|decimal|timestamp|(?:^|[-_ ])(?:amount|price|rate|date|"
    r"since|until|start|end|threshold|limit|fees|basis|quantity|acquired)$",
    re.IGNORECASE,
)


def _leaves(
    command: object, path: tuple[str, ...] = ()
) -> Iterator[tuple[str, TyperCommand]]:
    if isinstance(command, TyperGroup):
        for name, child in command.commands.items():
            yield from _leaves(child, (*path, name))
        return
    assert isinstance(command, TyperCommand)
    yield " ".join(path), command


def _json_cases() -> list[tuple[str, list[str], str, str]]:
    leaves = dict(_leaves(get_command(app)))
    return [
        case
        for case in CASES
        if any("--output" in param.opts for param in leaves[case[0]].params)
    ]


def _case_id(case: tuple[str, list[str], str, str]) -> str:
    return f"{case[0]} {case[2]}"


@pytest.mark.parametrize("case", CASES, ids=_case_id)
def test_mistyped_value_names_the_argument_and_form(
    case: tuple[str, list[str], str, str],
) -> None:
    path, argv, argument, expected = case

    result = CliRunner().invoke(app, [*path.split(), *argv])

    assert result.exit_code == 2, result.output
    assert f"{argument} {expected}, got 'junk'" in " ".join(result.stderr.split())
    assert result.stdout == ""


@pytest.mark.parametrize("case", _json_cases(), ids=_case_id)
def test_mistyped_value_is_valid_json_on_stdout(
    case: tuple[str, list[str], str, str],
) -> None:
    path, argv, argument, expected = case

    result = CliRunner().invoke(app, [*path.split(), *argv, "--output", "json"])

    assert result.exit_code == 2, result.output
    envelope = json.loads(result.stdout)
    assert envelope["status"] == "error"
    assert envelope["error"]["code"] == "infra_invalid_input"
    assert envelope["error"]["message"] == f"{argument} {expected}, got 'junk'"
    assert result.stderr == ""


@pytest.mark.parametrize("value", ["NaN", "Infinity"])
def test_amount_must_be_finite(value: str) -> None:
    result = CliRunner().invoke(app, ["transactions", "splits", "add", "T1", value])

    assert result.exit_code == 2, result.output
    assert f"AMOUNT must be a finite number, got '{value}'" in result.stderr


def test_every_date_and_amount_argument_has_a_case() -> None:
    """A new option that skips the shared parsers fails here, not in a traceback."""
    covered = {(path, argument) for path, _, argument, _ in CASES}
    found: set[tuple[str, str]] = set()
    for path, command in _leaves(get_command(app)):
        if path.split()[0] in OWN_PARSING:
            continue
        for param in command.params:
            assert isinstance(param, TyperArgument | TyperOption)
            if param.bare_type() not in {"str", "list[str]", "float"}:
                continue
            help_text = getattr(param, "help", None) or ""
            name = next(
                (opt for opt in param.opts if opt.startswith("--")),
                (param.metavar or param.name or "").upper(),
            )
            if not (
                _NAMES_A_DATE_OR_AMOUNT.search(name)
                or _NAMES_A_DATE_OR_AMOUNT.search(help_text)
            ):
                continue
            found.add((path, name))
    assert ("transactions list", "--from") in found
    assert found - covered == set()


def test_no_command_module_parses_a_date_or_number_by_hand() -> None:
    commands = Path(__file__).parents[3] / "src/moneybin/cli/commands"
    # logs.py reads timestamps out of log lines and its own --since window.
    exempt = {"logs.py"}
    offenders: list[str] = []
    for module in sorted(commands.rglob("*.py")):
        if module.name in exempt:
            continue
        for node in ast.walk(ast.parse(module.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            by_hand = (
                isinstance(func, ast.Attribute)
                and func.attr in {"fromisoformat", "strptime"}
            ) or (
                isinstance(func, ast.Name)
                and func.id == "Decimal"
                # A literal, or str() of a number the service returned.
                and not isinstance(node.args[0], ast.Constant | ast.Call)
            )
            if by_hand:
                offenders.append(f"{module.relative_to(commands)}:{node.lineno}")
    assert offenders == []
