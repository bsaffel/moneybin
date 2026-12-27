"""Next steps are echoed raw, so file-derived text must not steer the terminal."""

import pytest

from moneybin.cli.commands import import_cmd


def test_echo_next_steps_withholds_a_command_holding_control_characters(
    capsys: pytest.CaptureFixture[str],
) -> None:
    import_cmd._echo_next_steps([  # pyright: ignore[reportPrivateUsage]  # the echo is the subject
        "Accept the proposed columns: `moneybin import confirm 'a\x1b[2Jb.csv'`",
        "Correct a column: `moneybin import confirm plain.csv`",
    ])

    out = capsys.readouterr().out
    assert "\x1b" not in out
    assert "Accept the proposed columns: (not shown" in out
    assert "Correct a column: `moneybin import confirm plain.csv`" in out
