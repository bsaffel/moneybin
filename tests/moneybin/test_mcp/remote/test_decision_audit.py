"""Owner decisions emit bounded audit metadata without secret or free-form terms."""

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

from moneybin.mcp.remote import observability
from moneybin.privacy.authorization import VerifiedConnection
from moneybin.privacy.log import read_privacy_events_page
from moneybin.privacy.taxonomy import DataClass
from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment
from moneybin.services.remote_access.state import RemoteGrant


def test_approval_audit_records_safe_references_and_complete_permission_metadata(
    tmp_path: Path,
) -> None:
    deployment = ProfileDeployment(
        profile_id="private-profile-sentinel",
        resource_url="https://remote.example.test/mcp",
        identity_issuer="https://identity.example.test",
        owner_subject="PRIVATE-OWNER-SENTINEL",
        state_dir=tmp_path / "PRIVATE-PATH-SENTINEL",
    )
    approval = GrantApproval(
        connection=VerifiedConnection(
            issuer=deployment.identity_issuer,
            subject=deployment.owner_subject,
            client_id="PRIVATE-CLIENT-SENTINEL",
            connection_id="PRIVATE-CONNECTION-SENTINEL",
            resource=deployment.resource_url,
        ),
        operations=frozenset({"reports.read", "accounts.read"}),
        classes=frozenset({DataClass.AGGREGATE, DataClass.BALANCE}),
        purpose="PRIVATE-PURPOSE-SENTINEL",
        expires_at=datetime.now(UTC) + timedelta(hours=1),
        policy_version="PRIVATE-POLICY-SENTINEL",
    )
    grant = RemoteGrant(
        id="PRIVATE-GRANT-SENTINEL",
        approval=approval,
        revision=1,
        revoked=False,
        epoch="PRIVATE-EPOCH-SENTINEL",
    )
    observability.record_approval(deployment, grant)
    events = read_privacy_events_page({}, limit=10).events
    assert len(events) == 1
    event = events[0]
    assert event["action"] == "remote.approved"
    assert event["operations"] == ["accounts.read", "reports.read"]
    assert event["classes"] == sorted(item.value for item in approval.classes)
    assert event["operation_count"] == event["class_count"] == 2
    assert approval.expires_at is not None
    assert event["expires_at"] == approval.expires_at.isoformat()
    for field in ("profile_ref", "client_ref", "grant_ref"):
        assert len(event[field]) == 64
        assert set(event[field]) <= set("0123456789abcdef")
    assert "SENTINEL" not in json.dumps(events).upper()
    observability.record_approval(deployment, grant)
    assert len(read_privacy_events_page({}, limit=10).events) == 2


def test_local_lock_and_unlock_decisions_are_not_coalesced() -> None:
    observability.record_owner_decision("remote.locked")
    observability.record_owner_decision("remote.unlocked")
    observability.record_owner_decision("remote.locked")
    events = read_privacy_events_page({}, limit=10).events
    assert [event["action"] for event in events] == [
        "remote.locked",
        "remote.unlocked",
        "remote.locked",
    ]
    assert all(event["reason"] == "owner" for event in events)


def test_remembered_disclosure_audit_has_no_expiration(tmp_path: Path) -> None:
    from tests.moneybin.test_mcp.remote.test_state import (
        make_deployment,
        make_remembered_approval,
    )

    deployment = make_deployment(tmp_path)
    grant = RemoteGrant(
        id="grant",
        approval=make_remembered_approval(deployment),
        revision=1,
        revoked=False,
        epoch="epoch",
    )
    observability.record_approval(deployment, grant)
    event = read_privacy_events_page({}, limit=10).events[0]
    assert event["expires_at"] is None
    assert event["remembered"] is True
