"""Every everyday command offers ``--output json``; the exceptions are named.

A script that cannot read a command's result has to parse prose. The option is
declared per command, so nothing but this walk notices a new one without it.
"""

from collections.abc import Iterator
from typing import Any

import typer

from moneybin.cli.main import app
from moneybin.cli.output import OutputFormat

# Maintenance and developer groups. A command here may offer JSON; none has to.
_EXEMPT_GROUPS = {
    ("db",): "database maintenance",
    ("mcp",): "sets up or runs the AI server",
    ("synthetic",): "developer data generator",
    ("transform",): "developer pipeline steps",
}

# Set equality below: a command that gains the option must leave this list.
_WITHOUT_JSON = {
    ("budget", "delete"): "stub: exits 1 and changes nothing",
    ("budget", "set"): "stub: exits 1 and changes nothing",
    ("investments", "prices", "token"): "asks for a secret at the terminal",
    ("privacy", "redact"): "a text filter: its stdout is the redacted text",
    ("sync", "key", "rotate"): "stub: exits 1 and changes nothing",
    ("sync", "key", "status"): "text only by design; `sync status` carries it as JSON",
    ("sync", "schedule", "_run"): "run by the scheduler, not by a person",
    ("transactions", "categorize", "export-uncategorized"): (
        "its output is itself a JSON document; --output names the file"
    ),
    ("transactions", "categorize", "ml", "apply"): "stub: exits 1",
    ("transactions", "categorize", "ml", "status"): "stub: exits 1",
    ("transactions", "categorize", "ml", "train"): "stub: exits 1",
}


def _leaves(command: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[Any, ...]]:
    children = getattr(command, "commands", None)
    if children is None:
        yield path, command
        return
    for name, child in children.items():
        yield from _leaves(child, (*path, name))


def _offers_json(command: Any) -> bool:
    # `export-uncategorized --output` is a file path, so the name is not enough.
    return any(
        "--output" in option.opts and option.default == OutputFormat.TEXT
        for option in command.params
    )


def test_every_everyday_command_offers_json_output() -> None:
    root = typer.main.get_command(app)
    without = {
        path
        for path, command in _leaves(root)
        if (path[0],) not in _EXEMPT_GROUPS and not _offers_json(command)
    }
    assert without == set(_WITHOUT_JSON), (
        "Add `output: OutputFormat = output_option` and `render_or_json` to a new "
        "command, or drop a command that now has them from _WITHOUT_JSON."
    )
