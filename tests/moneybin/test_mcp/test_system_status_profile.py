"""``system_status`` must name the profile the server is actually bound to.

A client keeps the profile its server started with, while the CLI follows the
saved default. With no profile in the response, an agent on the wrong one sees
a coherent overview and can write to it.
"""

from __future__ import annotations

from typing import Any

import pytest

from moneybin.config import get_current_profile
from moneybin.database import DatabaseLockError, get_database
from moneybin.mcp.tools.system import system_status

pytestmark = pytest.mark.unit


async def _profile_block() -> dict[str, Any]:
    envelope = (await system_status(sections=["overview"])).to_dict()
    return envelope["data"]["sections"][0]["overview"]["profile"]


@pytest.mark.usefixtures("mcp_db")
async def test_overview_names_the_bound_profile_and_nothing_else() -> None:
    """Exact equality keeps a database or home path out of the block."""
    assert await _profile_block() == {
        "name": get_current_profile(),
        "kind": "personal",
    }


@pytest.mark.usefixtures("mcp_db")
async def test_generated_records_beside_imported_ones_read_as_mixed() -> None:
    """The fixture profile already holds imported balances."""
    with get_database(read_only=False) as db:
        db.execute(
            "INSERT INTO raw.tabular_transactions "
            "(transaction_id, source_account_key, transaction_date, amount, "
            "source_file, source_type, source_origin, import_id) "
            "VALUES ('s1', 'k', DATE '2025-01-01', -5.00, "
            "'synthetic://basic/42/checking', 'csv', 'o', 'i')"
        )

    assert (await _profile_block())["kind"] == "mixed"


@pytest.mark.usefixtures("mcp_db")
async def test_locked_database_still_names_the_profile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The name needs no read; the kind does, so it is unknown, not guessed."""

    def _locked(*_args: object, **_kwargs: object) -> object:
        raise DatabaseLockError("a writer holds the lock")

    monkeypatch.setattr("moneybin.database.get_database", _locked)

    assert await _profile_block() == {"name": get_current_profile(), "kind": None}
