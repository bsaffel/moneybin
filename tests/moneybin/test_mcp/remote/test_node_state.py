"""Offline preflight inspects routing metadata without exposing node credentials."""

import base64
import json
import os
from copy import deepcopy
from pathlib import Path
from typing import Any

import pytest

from moneybin.mcp.remote.node import TailscaleNode
from moneybin.mcp.remote.node_state import (
    SavedNodeStateError,
    verify_saved_node_state,
    verify_saved_node_state_bytes,
)
from moneybin.services.remote_access.supervisor import ProfileOwnership

_ERROR = "Saved Tailscale state requires explicit local recovery."
_EXPECTED = {
    "TCP": {"443": {"HTTPS": True}},
    "Web": {
        "node-a.tail123.ts.net:443": {"Handlers": {"/": {"Proxy": "unix:mcp.sock"}}}
    },
    "AllowFunnel": {"node-a.tail123.ts.net:443": True},
}


def _encode(value: bytes) -> str:
    return base64.b64encode(value).decode("ascii")


def _metadata(*, config: Any = _EXPECTED) -> dict[str, str]:
    return {
        "_machinekey": _encode(b"synthetic-credential-not-json-do-not-decode"),
        "profile-a123": _encode(b"synthetic-private-preferences-not-json"),
        "_current-profile": _encode(b"profile-a123"),
        "_profiles": _encode(
            json.dumps({
                "a123": {"ID": "a123", "Key": "profile-a123", "NodeID": "node-a"},
            }).encode()
        ),
        "_serve/a123": _encode(json.dumps(config).encode()),
    }


def _wire(values: dict[str, Any] | None = None) -> bytes:
    return json.dumps(_metadata() if values is None else values).encode()


def _verify(contents: bytes, **changes: Any) -> None:
    values: dict[str, Any] = {
        "expected_node_id": "node-a",
        "expected_config": _EXPECTED,
        **changes,
    }
    verify_saved_node_state_bytes(contents, **values)


def _node(owner: ProfileOwnership, **changes: Any) -> TailscaleNode:
    values: dict[str, Any] = {
        "state_dir": owner.state_dir,
        "generation": owner.generation,
        "cli_path": Path("/synthetic/tailscale"),
        "daemon_path": Path("/synthetic/tailscaled"),
        **changes,
    }
    return TailscaleNode(**values)


def _write_state(owner: ProfileOwnership, contents: bytes) -> Path:
    directory = owner.state_dir / "tailscale"
    directory.mkdir(mode=0o700, exist_ok=True)
    path = directory / "tailscaled.state"
    path.write_bytes(contents)
    path.chmod(0o600)
    return path


def test_exact_routes_pass_without_decoding_credentials() -> None:
    _verify(_wire())
    values = _metadata()
    values["_serve/b456"] = _encode(b"{}")
    _verify(_wire(values))


def test_numeric_funnel_permission_is_not_a_boolean_permission() -> None:
    config: dict[str, Any] = deepcopy(_EXPECTED)
    config["AllowFunnel"]["node-a.tail123.ts.net:443"] = 1
    with pytest.raises(SavedNodeStateError):
        _verify(_wire(_metadata(config=config)))


def test_non_utf8_wire_format_is_not_a_pinned_filestore() -> None:
    with pytest.raises(SavedNodeStateError):
        _verify(
            "{}".encode("utf-16"),
            expected_node_id=None,
            expected_config={},
            allow_new=True,
        )


@pytest.mark.parametrize(
    "values", [{}, {"_machinekey": _encode(b"synthetic-key")}, _metadata(config={})]
)
def test_first_enrollment_accepts_recognized_state_with_no_saved_routes(
    values: dict[str, str],
) -> None:
    _verify(_wire(values), expected_node_id=None, expected_config={}, allow_new=True)


@pytest.mark.parametrize(
    "changes",
    [
        {"expected_node_id": None},
        {"expected_node_id": "wrong-node"},
        {"expected_node_id": ""},
        {"expected_node_id": " node-a"},
        {"expected_node_id": None, "allow_new": True},
        {"expected_config": {}},
    ],
)
def test_runtime_requires_pinned_identity_and_exact_routes(
    changes: dict[str, Any],
) -> None:
    with pytest.raises(SavedNodeStateError, match=_ERROR):
        _verify(_wire(), **changes)


@pytest.mark.parametrize(
    "key,value",
    [
        ("_current-profile", _encode(b"profile-b456")),
        ("_current-profile", "%%%"),
        ("_profiles", _encode(b"[]")),
        (
            "_profiles",
            _encode(b'{"a123":{"ID":"b456","Key":"profile-a123","NodeID":"node-a"}}'),
        ),
        (
            "_profiles",
            _encode(b'{"a123":{"ID":"a123","Key":"other","NodeID":"node-a"}}'),
        ),
        (
            "_profiles",
            _encode(b'{"a123":{"ID":"a123","Key":"profile-a123","NodeID":"node-b"}}'),
        ),
        ("_serve/a123", _encode(b'{"TCP":{"443":{"HTTPS":1}}}')),
        ("_serve/a123", _encode(b'{"AllowFunnel":{"extra:443":true}}')),
        ("_serve/b456", _encode(b'{"Web":{"extra:443":{}}}')),
        ("_serve/invalid", _encode(b"{}")),
        ("_serve/a123", _encode(b"null")),
        ("_serve/a123", "not_base64"),
        ("_daemon", _encode(b"legacy")),
    ],
)
def test_rejects_switched_malformed_or_extra_routing_metadata(
    key: str, value: str
) -> None:
    values = _metadata()
    values[key] = value
    with pytest.raises(SavedNodeStateError) as caught:
        _verify(_wire(values))
    assert str(caught.value) == _ERROR


@pytest.mark.parametrize(
    "contents",
    [
        b"",
        b"[]",
        b"null",
        b"{",
        b'{"secret":NaN}',
        b'{"key":"YWJj","nonce":"YWJj","data":"YWJj"}',
        b'{"unknown":"YWJj"}',
        b'{"_machinekey":123}',
        b'{"_machinekey":"%%%"}',
        b'{"_profiles":"e30=","_profiles":"e30="}',
        b" " * (1024 * 1024 + 1),
    ],
)
def test_invalid_outer_format_fails_without_echoing_contents(contents: bytes) -> None:
    with pytest.raises(SavedNodeStateError) as caught:
        _verify(contents, expected_node_id=None, expected_config={}, allow_new=True)
    assert str(caught.value) == _ERROR


@pytest.mark.parametrize(
    "inner",
    [
        b'{"a123":{"ID":"a123","ID":"b456","Key":"profile-a123","NodeID":"node-a"}}',
        b'{"a123":{"ID":"a123","Key":"profile-a123","NodeID":NaN}}',
        b'{"a123":{"ID":"a123","Key":"profile-a123","NodeID":"node-a"},"b456":{"ID":"b456","Key":"profile-a123","NodeID":"node-b"}}',
    ],
)
def test_duplicate_or_nonfinite_nested_metadata_is_rejected(inner: bytes) -> None:
    values = _metadata()
    values["_profiles"] = _encode(inner)
    with pytest.raises(SavedNodeStateError):
        _verify(_wire(values))


def test_secure_preflight_preserves_file_and_requires_live_matching_owner(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "profile") as owner:
        node = _node(owner)
        path = _write_state(owner, _wire())
        original = path.stat()
        verify_saved_node_state(
            node, owner, expected_node_id="node-a", expected_config=_EXPECTED
        )
        assert path.read_bytes() == _wire()
        assert path.stat().st_mtime_ns == original.st_mtime_ns
        with pytest.raises(SavedNodeStateError):
            verify_saved_node_state(
                _node(owner, generation="f" * 32),
                owner,
                expected_node_id="node-a",
                expected_config=_EXPECTED,
            )
    with pytest.raises(SavedNodeStateError):
        verify_saved_node_state(
            node, owner, expected_node_id="node-a", expected_config=_EXPECTED
        )


def test_missing_state_is_allowed_only_for_explicit_first_enrollment(
    tmp_path: Path,
) -> None:
    with ProfileOwnership(tmp_path / "profile") as owner:
        node = _node(owner)
        verify_saved_node_state(
            node, owner, expected_node_id=None, expected_config={}, allow_new=True
        )
        assert not (owner.state_dir / "tailscale").exists()
        invalid_requests: tuple[dict[str, Any], ...] = (
            {"expected_node_id": "node-a", "expected_config": _EXPECTED},
            {"expected_node_id": None, "expected_config": {}},
            {"expected_node_id": None, "expected_config": _EXPECTED, "allow_new": True},
        )
        for values in invalid_requests:
            with pytest.raises(SavedNodeStateError):
                verify_saved_node_state(node, owner, **values)


@pytest.mark.parametrize(
    "unsafe",
    [
        "mode",
        "symlink",
        "hardlink",
        "fifo",
        "directory",
        "parent-symlink",
        "parent-mode",
        "oversize",
    ],
)
def test_rejects_unsafe_fixed_state_file(tmp_path: Path, unsafe: str) -> None:
    with ProfileOwnership(tmp_path / "profile") as owner:
        path = _write_state(owner, _wire())
        if unsafe == "mode":
            path.chmod(0o644)
        elif unsafe == "symlink":
            path.rename(path.with_name("other"))
            path.symlink_to("other")
        elif unsafe == "hardlink":
            os.link(path, path.with_name("other"))
        elif unsafe == "fifo":
            path.unlink()
            os.mkfifo(path, mode=0o600)
        elif unsafe == "directory":
            path.unlink()
            path.mkdir(mode=0o700)
        elif unsafe == "parent-symlink":
            path.parent.rename(owner.state_dir / "other")
            (owner.state_dir / "tailscale").symlink_to(
                "other", target_is_directory=True
            )
        elif unsafe == "parent-mode":
            path.parent.chmod(0o755)
        else:
            path.write_bytes(b" " * (1024 * 1024 + 1))
        with pytest.raises(SavedNodeStateError) as caught:
            verify_saved_node_state(
                _node(owner),
                owner,
                expected_node_id="node-a",
                expected_config=_EXPECTED,
            )
        assert str(caught.value) == _ERROR


@pytest.mark.parametrize("mutation", ["mtime", "replacement"])
def test_rejects_state_changed_during_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mutation: str
) -> None:
    with ProfileOwnership(tmp_path / "profile") as owner:
        path = _write_state(owner, _wire())
        original_read = os.read
        changed = False

        def read(descriptor: int, length: int) -> bytes:
            nonlocal changed
            result = original_read(descriptor, length)
            if not changed:
                changed = True
                if mutation == "mtime":
                    info = path.stat()
                    os.utime(
                        path, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000)
                    )
                else:
                    path.rename(path.with_name("retired"))
                    path.write_bytes(_wire())
                    path.chmod(0o600)
            return result

        monkeypatch.setattr("moneybin.mcp.remote.node_state.os.read", read)
        with pytest.raises(SavedNodeStateError):
            verify_saved_node_state(
                _node(owner),
                owner,
                expected_node_id="node-a",
                expected_config=_EXPECTED,
            )
