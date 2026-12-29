"""Tests for inline CLI choice prompts."""

from __future__ import annotations

from typing import cast
from unittest.mock import MagicMock

import pytest
import typer
from prompt_toolkit.key_binding import KeyBindings
from prompt_toolkit.key_binding.key_processor import KeyPressEvent
from prompt_toolkit.keys import Keys

from moneybin.cli.prompts import Choice, choose_required
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols


def _policy(*, interactive: bool) -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=interactive,
        page=False,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=False,
        width=80,
        height=24,
        symbols=TerminalSymbols(success="OK", attention="!", failure="X", action=">"),
        minus="-",
    )


def test_explicit_choice_never_prompts() -> None:
    prompt_spy = MagicMock()

    assert (
        choose_required(
            "account-1",
            choices=(Choice("account-1", "Everyday · …1234"),),
            flag="--account",
            policy=_policy(interactive=False),
            prompt_input=prompt_spy,
        )
        == "account-1"
    )
    prompt_spy.assert_not_called()


def test_noninteractive_missing_choice_refuses_without_prompting() -> None:
    prompt_spy = MagicMock()

    with pytest.raises(typer.BadParameter, match="--account"):
        choose_required(
            None,
            choices=(Choice("account-1", "Everyday · …1234"),),
            flag="--account",
            policy=_policy(interactive=False),
            prompt_input=prompt_spy,
        )

    prompt_spy.assert_not_called()


_ACCOUNTS = (
    Choice("one", "Checking"),
    Choice("two", "Checking"),
    Choice("new", "Create a separate account"),
)


@pytest.mark.parametrize(
    ("typed", "problem"),
    [
        ("  ", "Nothing chosen, because Enter alone does not pick one."),
        ("0", "'0' is not one of the choices."),
        ("4", "'4' is not one of the choices."),
        ("Savings", "'Savings' is not one of the choices."),
        ("Checking", "More than one choice is called 'Checking'."),
    ],
)
def test_an_unusable_answer_is_explained_and_asked_again(
    typed: str, problem: str, capsys: pytest.CaptureFixture[str]
) -> None:
    prompt = MagicMock(side_effect=[typed, "2"])

    assert (
        choose_required(
            None,
            choices=_ACCOUNTS,
            flag="--account-binding",
            question="Which account is this?",
            policy=_policy(interactive=True),
            prompt_input=prompt,
        )
        == "two"
    )

    out = capsys.readouterr().out
    assert out == (
        "\nWhich account is this?\n"
        "  1. Checking\n  2. Checking\n  3. Create a separate account\n"
        f"{problem} Type a number from 1 to 3, or press Esc to stop.\n"
    )
    assert "--account-binding" not in str(prompt.call_args_list)


@pytest.mark.parametrize("typed", ["2", " 2 ", "Column: 1", "column: 1"])
def test_a_choice_is_picked_by_its_number_or_its_text(typed: str) -> None:
    assert (
        choose_required(
            None,
            choices=(Choice("a", "Column: 2"), Choice("b", "Column: 1")),
            flag="source column",
            policy=_policy(interactive=True),
            prompt_input=MagicMock(return_value=typed),
        )
        == "b"
    )


def test_text_that_is_a_number_beats_its_position() -> None:
    assert (
        choose_required(
            None,
            choices=(Choice("a", "2"), Choice("b", "Other")),
            flag="category",
            policy=_policy(interactive=True),
            prompt_input=MagicMock(return_value="2"),
        )
        == "a"
    )


def test_interrupt_cancels_the_choice() -> None:
    with pytest.raises(typer.Abort):
        choose_required(
            None,
            choices=(Choice("account-1", "Everyday · …1234"),),
            flag="--account",
            policy=_policy(interactive=True),
            prompt_input=MagicMock(side_effect=KeyboardInterrupt),
        )


def test_eof_cancels_the_choice() -> None:
    with pytest.raises(typer.Abort):
        choose_required(
            None,
            choices=(Choice("account-1", "Everyday · …1234"),),
            flag="--account",
            policy=_policy(interactive=True),
            prompt_input=MagicMock(side_effect=EOFError),
        )


def test_escape_binding_cancels_the_choice(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exercise the actual Prompt Toolkit Escape binding, not a mock shortcut."""
    import prompt_toolkit

    class _App:
        exception: BaseException | None = None

        def exit(self, *, exception: BaseException) -> None:
            self.exception = exception

        def invalidate(self) -> None:
            pass

    class _Event:
        app = _App()

    def prompt_with_escape(_: str, **kwargs: object) -> str:
        bindings = cast(KeyBindings, kwargs["key_bindings"])
        binding = bindings.get_bindings_for_keys((Keys.Escape,))[0]
        event = _Event()
        binding.call(cast(KeyPressEvent, event))
        assert event.app.exception is not None
        raise event.app.exception

    monkeypatch.setattr(prompt_toolkit, "prompt", prompt_with_escape)

    with pytest.raises(typer.Abort):
        choose_required(
            None,
            choices=(Choice("account-1", "Everyday · …1234"),),
            flag="--account",
            policy=_policy(interactive=True),
        )
