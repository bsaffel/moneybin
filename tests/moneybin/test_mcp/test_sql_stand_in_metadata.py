"""Masked SQL reads retain evidence for the account-resolution hint."""

import pytest

from moneybin.mcp.remote.egress import (
    _authorize_metadata,  # pyright: ignore[reportPrivateUsage]  # strict egress boundary
)
from moneybin.mcp.tools.sql import sql_query


@pytest.mark.integration
async def test_stand_in_hint_is_proven(mcp_db: object) -> None:
    envelope = await sql_query("SELECT routing_number FROM core.dim_accounts LIMIT 1")
    assert envelope.error is None
    assert envelope.actions
    _, facts = _authorize_metadata(envelope.to_dict(), envelope.metadata_disclosures)
    assert facts["actions"].matches(envelope.actions)
