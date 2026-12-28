"""Profile-bound remote deployment configuration and immutable approvals."""

from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from moneybin.config import MCPConfig


def deployment_data(tmp_path: Path) -> dict[str, object]:
    return {
        "profile_id": "demo-a",
        "resource_url": "https://mcp-a.example.com/mcp",
        "identity_issuer": "https://id-a.example.com",
        "owner_subject": "owner-a",
        "state_dir": tmp_path / "remote-a",
    }


def test_remote_disabled_by_default() -> None:
    remote = MCPConfig().remote
    assert remote.enabled is False
    assert remote.resource_url is None
    assert remote.identity_issuer is None
    assert remote.owner_subject is None
    assert remote.state_dir is None
    assert remote.model_dump(
        exclude={
            "enabled",
            "resource_url",
            "identity_issuer",
            "owner_subject",
            "state_dir",
            "upstream_client_id",
        }
    ) == {
        "unlock_lease_seconds": 3600,
        "grant_seconds": 86400,
        "access_token_seconds": 300,
        "authorization_seconds": 300,
        "max_pending_authorizations": 100,
        "max_request_bytes": 1048576,
        "request_body_timeout_seconds": 5,
        "max_result_bytes": 4194304,
        "protected_requests_per_minute": 60,
        "protected_burst": 10,
        "max_concurrent_operations": 4,
        "max_http_concurrency": 8,
        "anonymous_requests_per_minute": 20,
        "anonymous_burst": 5,
        "send_timeout_seconds": 5,
        "heartbeat_seconds": 1,
        "heartbeat_max_age_seconds": 3,
        "stop_grace_seconds": 5,
        "metadata_timeout_seconds": 5,
        "max_metadata_bytes": 262144,
        "max_auth_storage_bytes": 67108864,
    }


def test_remote_upstream_application_id_is_configuration_not_recipient() -> None:
    from moneybin.config import RemoteMCPConfig

    configured = RemoteMCPConfig(upstream_client_id="synthetic-pocket-app")
    assert configured.upstream_client_id == "synthetic-pocket-app"
    assert RemoteMCPConfig().upstream_client_id is None
    for value in ("", " ", "x" * 2049):
        with pytest.raises(ValidationError):
            RemoteMCPConfig(upstream_client_id=value)


def test_remote_config_requires_https_owner_and_finite_limits(tmp_path: Path) -> None:
    from moneybin.config import RemoteMCPConfig

    values = deployment_data(tmp_path)
    values.pop("profile_id")
    config = RemoteMCPConfig.model_validate({"enabled": True, **values})
    assert config.resource_url == "https://mcp-a.example.com/mcp"
    for field in values:
        with pytest.raises(ValidationError):
            RemoteMCPConfig.model_validate({"enabled": True, **values, field: None})


@pytest.mark.parametrize("field", ["resource_url", "identity_issuer"])
@pytest.mark.parametrize(
    "url",
    [
        "http://host.example/mcp",
        "https://user:pass@host.example/mcp",
        "https://host.example/mcp?",
        "https://host.example/mcp?q=1",
        "https://host.example/mcp#",
        "https://host.example/mcp#fragment",
        "https://HOST.example/mcp",
        "https://host.example:443/mcp",
        " https://host.example/mcp",
        "https://host.example/a/../mcp",
        "https://host.example\\mcp",
        "https://host.example:99999/mcp",
    ],
)
def test_remote_rejects_ambiguous_urls(field: str, url: str) -> None:
    from moneybin.config import RemoteMCPConfig

    with pytest.raises(ValidationError):
        RemoteMCPConfig.model_validate({field: url})


def test_remote_requires_distinct_origins_and_absolute_state(tmp_path: Path) -> None:
    from moneybin.config import RemoteMCPConfig

    with pytest.raises(ValidationError):
        RemoteMCPConfig(
            resource_url="https://host.example/mcp",
            identity_issuer="https://host.example",
        )
    config = RemoteMCPConfig(
        resource_url="https://host.example/mcp",
        identity_issuer="https://host.example:8443",
    )
    assert config.identity_issuer == "https://host.example:8443"
    with pytest.raises(ValidationError):
        RemoteMCPConfig(state_dir=Path("relative"))
    with pytest.raises(ValidationError):
        RemoteMCPConfig(owner_subject=" ")
    with pytest.raises(ValidationError):
        RemoteMCPConfig.model_validate({"unexpected_security_option": True})


@pytest.mark.parametrize(
    "value", [0, -1, float("inf"), float("-inf"), float("nan"), 10**20]
)
def test_remote_limits_are_positive_finite_and_bounded(value: float) -> None:
    from moneybin.config import RemoteMCPConfig

    for field in RemoteMCPConfig.model_fields:
        if field.endswith(("seconds", "bytes", "minute", "burst")) or field.startswith(
            "max_"
        ):
            with pytest.raises(ValidationError):
                RemoteMCPConfig.model_validate({field: value})


def test_remote_lease_grant_and_liveness_boundaries() -> None:
    from moneybin.config import RemoteMCPConfig

    config = RemoteMCPConfig(unlock_lease_seconds=28800, grant_seconds=604800)
    assert config.unlock_lease_seconds == 28800
    assert config.grant_seconds == 604800
    for values in (
        {"unlock_lease_seconds": 28801},
        {"grant_seconds": 604801},
        {"heartbeat_seconds": 1, "heartbeat_max_age_seconds": 0.5},
    ):
        with pytest.raises(ValidationError):
            RemoteMCPConfig.model_validate(values)


@pytest.mark.parametrize("timeout", [float("inf"), float("nan"), 31])
def test_remote_reuses_a_finite_bounded_tool_deadline(
    tmp_path: Path, timeout: float
) -> None:
    values = deployment_data(tmp_path)
    values.pop("profile_id")
    with pytest.raises(ValidationError):
        MCPConfig.model_validate({
            "remote": {"enabled": True, **values},
            "tool_timeout_seconds": timeout,
        })


def test_distinct_profile_secret_names(tmp_path: Path) -> None:
    from moneybin.secrets import REMOTE_MCP_STORAGE_KEY, SecretStore
    from moneybin.services.remote_access.models import ProfileDeployment

    deployment = ProfileDeployment.model_validate(deployment_data(tmp_path))
    a = SecretStore.for_remote("demo-a")
    b = SecretStore.for_remote("demo-b")
    entries = {
        ("moneybin-demo-a", REMOTE_MCP_STORAGE_KEY): "synthetic-a",
        ("moneybin-demo-b", REMOTE_MCP_STORAGE_KEY): "synthetic-b",
    }

    def read_key(service: str, name: str) -> str | None:
        return entries.get((service, name))

    with patch(
        "moneybin.secrets.keyring.get_password",
        side_effect=read_key,
    ):
        assert deployment.get_secret(a, REMOTE_MCP_STORAGE_KEY) == "synthetic-a"
        with pytest.raises(ValueError, match="profile"):
            deployment.get_secret(b, REMOTE_MCP_STORAGE_KEY)


def test_remote_does_not_auto_resolve_profile() -> None:
    from moneybin.secrets import SecretStore

    with patch(
        "moneybin.config.get_current_profile",
        side_effect=AssertionError("ambient profile lookup"),
    ):
        assert SecretStore.for_remote("demo-a").profile == "demo-a"
        for invalid in (None, "", " ", "Demo_A", "../demo-a"):
            with pytest.raises(ValueError):
                SecretStore.for_remote(invalid)


def test_remote_authority_anchor_uses_profile_bound_secure_storage(
    tmp_path: Path,
) -> None:
    from moneybin.secrets import REMOTE_MCP_AUTHORITY_ANCHOR_KEY, SecretStore
    from moneybin.services.remote_access.models import ProfileDeployment

    deployment = ProfileDeployment.model_validate(deployment_data(tmp_path))
    entries = {("moneybin-demo-a", "remote-mcp:authority-anchor"): "synthetic-anchor"}

    def read_key(service: str, name: str) -> str | None:
        return entries.get((service, name))

    with patch("moneybin.secrets.keyring.get_password", side_effect=read_key):
        assert (
            deployment.get_secret(
                SecretStore.for_remote("demo-a"), REMOTE_MCP_AUTHORITY_ANCHOR_KEY
            )
            == "synthetic-anchor"
        )


def test_remote_secret_never_uses_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from moneybin.secrets import (
        REMOTE_MCP_STORAGE_KEY,
        SecretNotFoundError,
        SecretStore,
    )
    from moneybin.services.remote_access.models import ProfileDeployment

    deployment = ProfileDeployment.model_validate(deployment_data(tmp_path))
    store = SecretStore.for_remote("demo-a")
    monkeypatch.setenv(
        store.env_var_name(REMOTE_MCP_STORAGE_KEY), "synthetic-environment-value"
    )
    with patch("moneybin.secrets.keyring.get_password", return_value=None):
        with pytest.raises(SecretNotFoundError):
            deployment.get_secret(store, REMOTE_MCP_STORAGE_KEY)
        with pytest.raises(ValueError):
            deployment.get_secret(SecretStore(profile="demo-a"), REMOTE_MCP_STORAGE_KEY)


@pytest.mark.parametrize(
    "values",
    [
        {"resource_url": "https://mcp.example.com/"},
        {"resource_url": "https://mcp.example.com/mcp/"},
        {"identity_issuer": "https://id.example.com/path"},
    ],
)
def test_remote_routes_are_exact(values: dict[str, str]) -> None:
    from moneybin.config import RemoteMCPConfig

    with pytest.raises(ValidationError):
        RemoteMCPConfig.model_validate(values)


def test_remote_validation_error_does_not_echo_configuration() -> None:
    from moneybin.config import RemoteMCPConfig

    with pytest.raises(ValidationError) as error:
        RemoteMCPConfig(
            resource_url="https://private-sentinel:private-sentinel@host.example/mcp"
        )
    assert "private-sentinel" not in str(error.value)


def test_deployment_and_approval_are_immutable(tmp_path: Path) -> None:
    from moneybin.privacy.authorization import VerifiedConnection
    from moneybin.privacy.taxonomy import DataClass
    from moneybin.services.remote_access.models import GrantApproval, ProfileDeployment

    deployment = ProfileDeployment.model_validate(deployment_data(tmp_path))
    connection = VerifiedConnection(
        issuer=deployment.identity_issuer,
        subject="owner-a",
        client_id="client-a",
        connection_id="server-bound-a",
        resource=deployment.resource_url,
    )
    approval = GrantApproval(
        connection=connection,
        operations=frozenset({"report"}),
        classes=frozenset({DataClass.BALANCE}),
        purpose="Personal analysis",
        expires_at=datetime(2030, 1, 1, tzinfo=UTC),
        policy_version="v1",
    )
    for model, field in (
        (deployment, "profile_id"),
        (connection, "client_id"),
        (approval, "purpose"),
    ):
        with pytest.raises(ValidationError):
            setattr(model, field, "changed")
    assert isinstance(approval.operations, frozenset)
    assert isinstance(approval.classes, frozenset)
    with pytest.raises(ValidationError):
        GrantApproval.model_validate({
            **approval.model_dump(),
            "expires_at": datetime(2030, 1, 1),
        })
    for field in ("purpose", "policy_version"):
        with pytest.raises(ValidationError):
            GrantApproval.model_validate({**approval.model_dump(), field: " "})
