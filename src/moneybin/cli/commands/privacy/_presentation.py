"""Shared human receipts for privacy commands."""

from __future__ import annotations

from moneybin.cli.output import emit_human_result
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import get_terminal_policy


def emit_receipt(title: str, pairs: list[tuple[str, str]]) -> None:
    """Print one unpaged operation result, including under quiet mode."""
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title)]),
        policy=get_terminal_policy(no_pager=True),
        finite_read=False,
        no_pager=True,
        receipt=True,
    )
