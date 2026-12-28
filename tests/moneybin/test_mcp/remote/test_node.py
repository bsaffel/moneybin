"""Node enrollment plans need no fabricated issuer, owner, or deployment URL."""

from pathlib import Path
from typing import Any

import pytest

from moneybin.mcp.remote.node import TailscaleNode


def _node(tmp_path: Path, **changes: Any) -> TailscaleNode:
    values: dict[str, Any] = {
        "state_dir": tmp_path / "profile-a",
        "generation": "a" * 32,
        "cli_path": Path("/opt/tailscale"),
        "daemon_path": Path("/opt/tailscaled"),
        **changes,
    }
    return TailscaleNode(**values)


def test_node_commands_bind_own_state_and_generation_without_public_identity(
    tmp_path: Path,
) -> None:
    node = _node(tmp_path)
    socket = "runtime-" + "a" * 32 + "/tailscale.sock"
    assert node.cwd == tmp_path / "profile-a"
    assert node.local_api_socket == node.cwd / socket
    assert node.cli_prefix == ("/opt/tailscale", f"--socket={socket}")
    assert node.daemon_argv == (
        "/opt/tailscaled",
        "--tun=userspace-networking",
        "--port=0",
        "--no-logs-no-support",
        f"--statedir={node.cwd / 'tailscale'}",
        f"--state={node.cwd / 'tailscale' / 'tailscaled.state'}",
        f"--socket={socket}",
    )
    assert node.status_argv == (
        "/opt/tailscale",
        f"--socket={socket}",
        "status",
        "--json",
    )
    assert node.serve_status_argv == (
        "/opt/tailscale",
        f"--socket={socket}",
        "serve",
        "status",
        "--json",
    )
    assert not node.cwd.exists()


@pytest.mark.parametrize("hostname", ["a", "opaque-node-82d", "a" * 63])
def test_operator_enrollment_declines_host_network_configuration(
    tmp_path: Path, hostname: str
) -> None:
    assert _node(tmp_path).enrollment_argv(hostname) == (
        "/opt/tailscale",
        "--socket=runtime-" + "a" * 32 + "/tailscale.sock",
        "up",
        f"--hostname={hostname}",
        "--accept-dns=false",
        "--accept-routes=false",
        "--advertise-routes=",
        "--advertise-exit-node=false",
        "--exit-node=",
        "--ssh=false",
    )


@pytest.mark.parametrize(
    "hostname",
    [
        "",
        " ",
        "HOST",
        "-host",
        "host-",
        "a" * 64,
        "host.ts.net",
        "../host",
        "--auth-key=secret",
        "host --reset",
        "host\n--ssh",
        "host\x00",
        "höst",
    ],
)
def test_enrollment_rejects_noncanonical_labels(tmp_path: Path, hostname: str) -> None:
    with pytest.raises(ValueError):
        _node(tmp_path).enrollment_argv(hostname)


@pytest.mark.parametrize(
    "changes",
    [
        {"generation": ""},
        {"generation": "../other"},
        {"generation": "A" * 32},
        {"state_dir": Path("relative")},
        {"state_dir": Path("/")},
        {"state_dir": Path("/private/../other")},
        {"cli_path": Path("tailscale")},
        {"daemon_path": Path("tailscaled")},
        {"cli_path": Path("/opt/../tailscale")},
        {"daemon_path": Path("/opt/tailscaled\x00")},
    ],
)
def test_rejects_unsafe_node_paths_and_generation(
    tmp_path: Path, changes: dict[str, Any]
) -> None:
    with pytest.raises(ValueError):
        _node(tmp_path, **changes)


def test_nodes_have_distinct_state_and_generation_control_paths(tmp_path: Path) -> None:
    first = _node(tmp_path)
    second = _node(tmp_path, state_dir=tmp_path / "profile-b", generation="b" * 32)
    replacement = _node(tmp_path, generation="c" * 32)
    assert (
        len({
            first.local_api_socket,
            second.local_api_socket,
            replacement.local_api_socket,
        })
        == 3
    )
    assert first.daemon_argv != second.daemon_argv
    assert first.status_argv != replacement.status_argv
