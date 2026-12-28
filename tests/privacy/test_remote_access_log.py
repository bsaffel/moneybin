"""Remote security audit fields cannot carry arbitrary caller content."""

from typing import Any

import pytest


def test_remote_access_event_contains_only_bounded_security_metadata() -> None:
    from moneybin.privacy.log import build_remote_access_event

    event = build_remote_access_event(
        action="remote.denied", reason="disclosure", operation="reports.read"
    )
    assert set(event) == {"ts", "actor", "action", "reason", "operation"}
    assert event["actor"] == "remote_mcp"
    assert event["action"] == "remote.denied"
    assert event["operation"] == "reports.read"


@pytest.mark.parametrize("field", ["action", "reason", "operation"])
def test_remote_access_event_rejects_unbounded_fields(field: str) -> None:
    from moneybin.privacy.log import build_remote_access_event

    arguments: Any = {"action": "remote.denied", "reason": "unknown"}
    arguments[field] = "PRIVATE_SENTINEL"
    with pytest.raises(ValueError, match="Unsupported remote audit field") as error:
        build_remote_access_event(**arguments)
    assert "PRIVATE_SENTINEL" not in str(error.value)
