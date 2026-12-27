"""Structural guardrail: recovery hints must name a command that still exists.

`moneybin review` replaced the per-queue commands below. A grep-shaped guard is
the right shape here because the defect is a *string*: the hint sites are
messages and MCP `actions[]` entries, so no type, import, or call-graph check
can see them, and the wrong name creeps back one line at a time.
"""

from __future__ import annotations

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[3]
SOURCE_ROOT = REPO_ROOT / "src" / "moneybin"

REMOVED_COMMANDS = (
    "transactions review",
    "transactions matches pending",
    "transactions matches history",
    "transactions matches set",
    "categorize auto review",
    "categorize auto accept",
    "rules list-conflicts",
    "rules resolve",
    "links pending",
    "links history",
    "links set",
    "investments matches pending",
    "investments matches history",
    "mappings pending",
    "mappings set",
)


def test_no_message_names_a_removed_review_command() -> None:
    offenders = [
        f"{path.relative_to(REPO_ROOT)}:{lineno}"
        for path in sorted(SOURCE_ROOT.rglob("*.py"))
        for lineno, line in enumerate(
            path.read_text(encoding="utf-8").splitlines(), start=1
        )
        if any(command in line for command in REMOVED_COMMANDS)
    ]
    assert not offenders, (
        "These lines name a command that `moneybin review list` and `moneybin "
        "review decide` replaced:\n  " + "\n  ".join(offenders)
    )
