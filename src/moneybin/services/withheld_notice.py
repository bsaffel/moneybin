"""What staging held back, as data any surface can word for its own reader.

Stdlib-only for the same reason as ``refresh_outcome``, which embeds it: that
carrier sits on the CLI's cold-start path.
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass, field


@dataclass(frozen=True)
class Repair:
    """One repair, spelled for both surfaces."""

    rationale: str
    command: tuple[str, ...]  # CLI argv after ``moneybin``
    tool: str
    arguments: dict[str, object] = field(default_factory=dict)

    @property
    def tool_call(self) -> str:
        """The MCP spelling, for ``actions[]``."""
        arguments = ", ".join(f"{k}={v!r}" for k, v in self.arguments.items())
        return f"{self.tool}({arguments})"


@dataclass(frozen=True)
class WithheldAccounts:
    """What is held back, and what repairs it. Never carries an account key."""

    account_count: int = 0
    transaction_count: int = 0
    #: Manual entries whose account MoneyBin no longer has an id for.
    manual_count: int = 0
    #: Imported files no longer where they were imported from or archived to.
    missing_files: tuple[str, ...] = ()
    #: (connection id, sheet URL) bound to an account nothing can identify.
    unidentified_sheets: tuple[tuple[str, str], ...] = ()
    repairs: tuple[Repair, ...] = ()

    def __bool__(self) -> bool:
        """True when anything at all is held back."""
        return bool(self.account_count or self.manual_count)

    @property
    def summary(self) -> str:
        """What is missing and why, in counts and file paths only."""
        parts: list[str] = []
        if self.account_count:
            parts.append(
                f"{self.account_count} imported account(s) with "
                f"{self.transaction_count} transaction(s) are not linked to a "
                "MoneyBin account, so they are left out of accounts, "
                "transactions and reports. Net worth, income and spending totals "
                "are incomplete until they are linked. The imported data is still "
                "stored."
            )
        if self.manual_count:
            parts.append(
                f"{self.manual_count} manual transaction(s) belong to an account "
                "MoneyBin no longer has, so they are left out and totals are "
                "incomplete. If an undo removed "
                "the account, find it with `moneybin system audit history` and "
                "reverse it with `moneybin system audit undo`."
            )
        if self.missing_files:
            parts.append(
                f"{len(self.missing_files)} source file(s) are no longer where "
                f"they were imported from: {', '.join(self.missing_files)}. Move "
                "each one back, or download the same dates from the institution "
                "again, then run `moneybin import files <path> --force`."
            )
        parts.extend(
            f"Google Sheets connection {connection_id} does not say which account "
            "it belongs to, so it has to be connected again. Find the account with "
            "`moneybin accounts list`, then run `moneybin gsheet disconnect "
            f"{connection_id} --purge` and `moneybin gsheet connect "
            f"{shlex.quote(url)} --account-id <id>`. The purge deletes MoneyBin's "
            "copy of the rows, not the sheet. Notes and categories you added to "
            "them do not carry over."
            for connection_id, url in self.unidentified_sheets
        )
        return " ".join(parts)

    @property
    def agent_hints(self) -> list[str]:
        """The notice as MCP ``actions[]`` entries, or nothing."""
        if not self:
            return []
        return [self.summary, *(f"{r.rationale} {r.tool_call}" for r in self.repairs)]
