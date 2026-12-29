"""Focused, inline prompts for required CLI choices."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import typer

from moneybin.cli.terminal import TerminalPolicy


@dataclass(frozen=True, slots=True)
class Choice:
    """One readable label mapped to the stable value a service accepts."""

    value: str
    label: str


def choose_required(
    provided: str | None,
    *,
    choices: Sequence[Choice],
    flag: str,
    policy: TerminalPolicy,
    question: str = "",
    validate_choice: Callable[[str], str] | None = None,
    prompt_input: Callable[..., str] | None = None,
) -> str:
    """Return an explicit choice or ask for one in an interactive terminal.

    The terminal lists the choices under ``question`` and takes a number or the
    choice's text. Enter alone never picks one: it explains and asks again.

    The optional validator keeps prompt answers on the same validation path as
    explicit flags.  Prompt Toolkit stays lazy so help and scripted calls do
    not import terminal input machinery or consume stdin.
    """
    validate = validate_choice or _identity
    if provided is not None:
        return validate(provided)
    if not choices:
        raise typer.BadParameter(
            f"No choices are available; pass {flag} when a target exists.",
            param_hint=flag,
        )
    if not policy.interactive:
        raise typer.BadParameter(
            f"{flag} is required when input is not an interactive terminal.",
            param_hint=flag,
        )

    from moneybin.cli.utils import terminal_safe_line

    # A label can hold text from the imported file.
    labels = [terminal_safe_line(choice.label) for choice in choices]
    if prompt_input is None:
        prompt_input = _prompt_input(labels)
    typer.echo(f"\n{terminal_safe_line(question or f'Choose {flag}:')}")
    for number, label in enumerate(labels, start=1):
        typer.echo(f"  {number}. {label}")
    while True:
        try:
            answer = prompt_input("Type a number or a choice: ").strip()
        except (EOFError, KeyboardInterrupt):
            raise typer.Abort() from None
        matches = _matching(answer, labels)
        if len(matches) == 1:
            return validate(choices[matches[0]].value)
        if not answer:
            problem = "Nothing chosen, because Enter alone does not pick one."
        elif matches:
            problem = f"More than one choice is called {answer!r}."
        else:
            problem = f"{answer!r} is not one of the choices."
        typer.echo(
            f"{problem} Type a number from 1 to {len(choices)}, or press Esc to stop."
        )


def _matching(answer: str, labels: Sequence[str]) -> list[int]:
    """The choices an answer names, by its text first and then by its number."""
    named = [i for i, label in enumerate(labels) if label == answer] or [
        i for i, label in enumerate(labels) if label.casefold() == answer.casefold()
    ]
    if named or not answer.isdecimal():
        return named
    index = int(answer) - 1
    return [index] if 0 <= index < len(labels) else []


def _identity(value: str) -> str:
    return value


def _prompt_input(labels: Sequence[str]) -> Callable[..., str]:
    """Build a no-history Prompt Toolkit input function only when needed."""
    from prompt_toolkit import prompt
    from prompt_toolkit.completion import WordCompleter
    from prompt_toolkit.key_binding import KeyBindings

    key_bindings = KeyBindings()

    @key_bindings.add("escape")
    def _cancel(event: object) -> None:
        event.app.exit(exception=EOFError())  # type: ignore[attr-defined]

    _ = _cancel

    completer = WordCompleter(
        labels, ignore_case=True, match_middle=True, sentence=True
    )

    def read(message: str) -> str:
        return prompt(
            message,
            completer=completer,
            complete_while_typing=True,
            key_bindings=key_bindings,
        )

    return read
