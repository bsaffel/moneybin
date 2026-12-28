"""Standard Tailscale commands stay confined to one pinned profile node."""

from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from moneybin.mcp.remote.ingress import TailscaleIngress
from moneybin.services.remote_access.models import ProfileDeployment


def _deployment(tmp_path: Path, **changes: Any) -> ProfileDeployment:
    return ProfileDeployment.model_validate({
        "profile_id": "synthetic-a",
        "resource_url": "https://node-a.tail123.ts.net/mcp",
        "identity_issuer": "https://node-a.tail123.ts.net:8443",
        "owner_subject": "synthetic-owner",
        "state_dir": tmp_path / "profile-a",
        **changes,
    })


def _ingress(tmp_path: Path, **changes: Any) -> TailscaleIngress:
    return TailscaleIngress(
        deployment=_deployment(tmp_path, **changes),
        generation="a" * 32,
        cli_path=Path("/opt/tailscale/tailscale"),
        daemon_path=Path("/opt/tailscale/tailscaled"),
    )


def _serve_config() -> dict[str, Any]:
    return {
        "TCP": {"443": {"HTTPS": True}, "8443": {"HTTPS": True}},
        "Web": {
            "node-a.tail123.ts.net:443": {
                "Handlers": {"/": {"Proxy": "unix:mcp.sock"}}
            },
            "node-a.tail123.ts.net:8443": {
                "Handlers": {"/": {"Proxy": "unix:identity.sock"}}
            },
        },
        "AllowFunnel": {
            "node-a.tail123.ts.net:443": True,
            "node-a.tail123.ts.net:8443": True,
        },
    }


def test_commands_use_owned_daemon_state_and_generation_socket(tmp_path: Path) -> None:
    ingress = _ingress(tmp_path)
    socket_name = "runtime-" + "a" * 32 + "/tailscale.sock"
    assert ingress.cwd == tmp_path / "profile-a"
    assert ingress.local_api_socket == ingress.cwd / socket_name
    assert ingress.daemon_argv == (
        "/opt/tailscale/tailscaled",
        "--tun=userspace-networking",
        "--port=0",
        "--no-logs-no-support",
        f"--statedir={ingress.cwd / 'tailscale'}",
        f"--state={ingress.cwd / 'tailscale' / 'tailscaled.state'}",
        f"--socket={socket_name}",
    )
    assert ingress.status_argv == (
        "/opt/tailscale/tailscale",
        f"--socket={socket_name}",
        "status",
        "--json",
    )
    assert ingress.serve_status_argv == (
        "/opt/tailscale/tailscale",
        f"--socket={socket_name}",
        "serve",
        "status",
        "--json",
    )
    assert ingress.privileged_setup_argvs == (
        (
            "/opt/tailscale/tailscale",
            f"--socket={socket_name}",
            "funnel",
            "--bg",
            "--https=443",
            "unix:mcp.sock",
        ),
        (
            "/opt/tailscale/tailscale",
            f"--socket={socket_name}",
            "funnel",
            "--bg",
            "--https=8443",
            "unix:identity.sock",
        ),
    )
    assert not ingress.cwd.exists()


def test_local_api_socket_is_owned_and_cleaned_with_its_generation(
    tmp_path: Path,
) -> None:
    from moneybin.services.remote_access.supervisor import ProfileOwnership
    from tests.moneybin.test_mcp.remote.test_supervisor import bind_socket

    with ProfileOwnership(tmp_path / "profile-a") as owner:
        ingress = TailscaleIngress(
            deployment=_deployment(tmp_path),
            generation=owner.generation,
            cli_path=Path("/synthetic/tailscale"),
            daemon_path=Path("/synthetic/tailscaled"),
        )
        path = ingress.local_api_socket
        assert path == owner.endpoint_path("tailscale.sock")
        relative = str(path.relative_to(ingress.cwd))
        assert len(relative.encode()) < 104
        assert f"--socket={relative}" in ingress.daemon_argv
        assert f"--socket={relative}" in ingress.status_argv
        bind_socket(path.parent, path.name)
        owner.record_socket(path)
    assert not path.exists()


@pytest.mark.parametrize(
    "resource,issuer",
    [
        ("https://node-a.tail123.ts.net:10000/mcp", "https://node-a.tail123.ts.net"),
        ("https://node-a.tail123.ts.net/mcp", "https://node-a.tail123.ts.net:8443/"),
        (
            "https://node-a.tail123.ts.net:8443/mcp",
            "https://node-a.tail123.ts.net:10000",
        ),
    ],
)
def test_allowed_port_permutations(tmp_path: Path, resource: str, issuer: str) -> None:
    ingress = _ingress(tmp_path, resource_url=resource, identity_issuer=issuer)
    assert ingress.deployment.identity_issuer == issuer
    assert len(ingress.privileged_setup_argvs) == 2
    ingress.validate_serve_config(ingress.expected_serve_config())


@pytest.mark.parametrize(
    "changes",
    [
        {"resource_url": "https://node-a.tail123.ts.net:444/mcp"},
        {"identity_issuer": "https://node-a.tail123.ts.net:9999"},
        {"identity_issuer": "https://node-b.tail123.ts.net:8443"},
        {"identity_issuer": "https://node-a.tail123.ts.net:8443/login"},
        {"resource_url": "https://node-a.tail123.ts.net/nested/mcp"},
        {"resource_url": "https://node-a.tail123.ts.net.evil.example/mcp"},
        {
            "resource_url": "https://node-a.tail123.ts.net/mcp",
            "identity_issuer": "https://node-a.tail123.ts.net",
        },
        {
            "resource_url": "https://node-a.ts.net/mcp",
            "identity_issuer": "https://node-a.ts.net:8443",
        },
        {
            "resource_url": "https://-node.tail123.ts.net/mcp",
            "identity_issuer": "https://-node.tail123.ts.net:8443",
        },
    ],
)
def test_rejects_layouts_not_owned_by_one_funnel_node(
    tmp_path: Path, changes: dict[str, str]
) -> None:
    with pytest.raises(ValueError):
        _ingress(tmp_path, **changes)


@pytest.mark.parametrize(
    "field,value",
    [
        ("generation", "../other"),
        ("generation", "A" * 32),
        ("generation", ""),
        ("cli_path", Path("tailscale")),
        ("daemon_path", Path("/opt/../tailscaled")),
        ("cli_path", Path("/opt/tailscale\x00")),
    ],
)
def test_rejects_unsafe_command_inputs(
    tmp_path: Path, field: str, value: object
) -> None:
    fields: dict[str, Any] = {
        "deployment": _deployment(tmp_path),
        "generation": "a" * 32,
        "cli_path": Path("/opt/tailscale"),
        "daemon_path": Path("/opt/tailscaled"),
        field: value,
    }
    with pytest.raises(ValueError):
        TailscaleIngress(**fields)


def test_status_requires_actual_dns_name_and_pinned_node_id(tmp_path: Path) -> None:
    ingress = _ingress(tmp_path)
    status = {
        "BackendState": "Running",
        "Self": {"DNSName": "node-a.tail123.ts.net.", "ID": "node-id-a"},
        "Peer": {"other": {"DNSName": "node-b.tail123.ts.net."}},
    }
    ingress.validate_status(status, expected_node_id="node-id-a")
    for self_status in (
        {},
        {"DNSName": "node-a.tail123.ts.net.", "ID": "node-id-b"},
        {"DNSName": "renamed.tail123.ts.net.", "ID": "node-id-a"},
        {"DNSName": "node-a.tail123.ts.net.evil.", "ID": "node-id-a"},
        {"DNSName": "node-a.tail123.ts.net..", "ID": "node-id-a"},
        {"HostName": "node-a", "ID": "node-id-a"},
    ):
        with pytest.raises(ValueError):
            ingress.validate_status(
                {**status, "Self": self_status}, expected_node_id="node-id-a"
            )
    with pytest.raises(ValueError):
        ingress.validate_status(
            {**status, "BackendState": "NeedsLogin"}, expected_node_id="node-id-a"
        )
    with pytest.raises(ValueError):
        ingress.validate_status(status, expected_node_id="")


def test_expected_config_and_persisted_background_config_match(tmp_path: Path) -> None:
    ingress = _ingress(tmp_path)
    assert ingress.expected_serve_config() == _serve_config()
    config = _serve_config()
    ingress.validate_serve_config(config)
    ingress.validate_serve_config({**config, "Services": {}, "Foreground": {}})
    config["TCP"].clear()
    assert ingress.expected_serve_config() == _serve_config()


@pytest.mark.parametrize(
    "section,entry",
    [
        ("Services", {"svc:extra": {}}),
        ("Foreground", {"watcher": {"Web": {}}}),
        ("Unknown", {}),
        ("AllowFunnel", {"node-a.tail123.ts.net:443": True}),
        (
            "AllowFunnel",
            {"node-a.tail123.ts.net:443": 1, "node-a.tail123.ts.net:8443": True},
        ),
    ],
)
def test_rejects_extra_or_incomplete_persisted_config(
    tmp_path: Path, section: str, entry: dict[str, Any]
) -> None:
    config = {**_serve_config(), section: entry}
    with pytest.raises(ValueError):
        _ingress(tmp_path).validate_serve_config(config)


@pytest.mark.parametrize(
    "target",
    [
        "http://127.0.0.1:1234",
        "unix:../other/mcp.sock",
        "unix:/tmp/mcp.sock",
        "unix:identity.sock",
        "unix:mcp.sock/extra",
    ],
)
def test_rejects_retargeted_backend(tmp_path: Path, target: str) -> None:
    config = deepcopy(_serve_config())
    config["Web"]["node-a.tail123.ts.net:443"]["Handlers"]["/"]["Proxy"] = target
    with pytest.raises(ValueError):
        _ingress(tmp_path).validate_serve_config(config)


def test_rejects_extra_path_host_listener_and_handler_options(tmp_path: Path) -> None:
    for section, key, value in (
        ("Web", "evil.tail123.ts.net:443", {"Handlers": {}}),
        ("TCP", "10000", {"HTTPS": True}),
    ):
        config = _serve_config()
        config[section][key] = value
        with pytest.raises(ValueError):
            _ingress(tmp_path).validate_serve_config(config)
    for extra in (
        {"/admin": {"Proxy": "unix:identity.sock"}},
        {"/": {"Proxy": "unix:mcp.sock", "Path": "/private"}},
    ):
        config = _serve_config()
        config["Web"]["node-a.tail123.ts.net:443"]["Handlers"].update(extra)
        with pytest.raises(ValueError):
            _ingress(tmp_path).validate_serve_config(config)


def test_profiles_and_generations_do_not_share_control_or_state(tmp_path: Path) -> None:
    first = _ingress(tmp_path)
    second = TailscaleIngress(
        deployment=_deployment(
            tmp_path,
            profile_id="synthetic-b",
            state_dir=tmp_path / "profile-b",
            resource_url="https://node-b.tail123.ts.net/mcp",
            identity_issuer="https://node-b.tail123.ts.net:8443",
        ),
        generation="b" * 32,
        cli_path=first.cli_path,
        daemon_path=first.daemon_path,
    )
    assert first.local_api_socket != second.local_api_socket
    assert first.cwd != second.cwd
    with pytest.raises(ValueError):
        first.validate_serve_config(second.expected_serve_config())
