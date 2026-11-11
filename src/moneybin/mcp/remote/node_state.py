"""Read-only routing preflight for the pinned Tailscale 1.104.5 FileStore."""

from __future__ import annotations

import base64
import json
import os
import re
import stat
from collections.abc import Mapping
from contextlib import ExitStack
from typing import Any, NoReturn, cast

from moneybin.mcp.remote.node import TailscaleNode
from moneybin.services.remote_access.supervisor import (
    ProfileOwnership,
    open_state_directory,
)

_MAX_BYTES = 1024 * 1024
_ERROR = "Saved Tailscale state requires explicit local recovery."
_PROFILE_ID = re.compile(r"[a-f0-9]{4}\Z")
_BASE64 = re.compile(
    r"(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/][AQgw]==|[A-Za-z0-9+/]{2}[AEIMQUYcgkosw048]=)?\Z"
)
_SECTIONS = frozenset({"TCP", "Web", "Services", "Foreground", "AllowFunnel"})
_DIRECTORY_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC


class SavedNodeStateError(ValueError):
    """Saved node metadata cannot safely permit ingress restoration."""


def _reject(*_args: Any) -> NoReturn:
    raise SavedNodeStateError(_ERROR)


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            _reject()
        result[key] = value
    return result


def _document(contents: bytes) -> dict[str, Any]:
    value = json.loads(
        contents.decode("utf-8"), object_pairs_hook=_unique, parse_constant=_reject
    )
    if not isinstance(value, dict):
        _reject()
    return cast(dict[str, Any], value)


def _decode(value: str) -> bytes:
    return base64.b64decode(value, validate=True)


def _empty(config: Mapping[str, Any]) -> bool:
    return all(
        key in _SECTIONS and type(value) is dict and not value
        for key, value in config.items()
    )


def _canonical(config: Mapping[str, Any]) -> str:
    normalized = dict(config)
    for key in ("Services", "Foreground", "AllowFunnel"):
        if key in normalized and type(normalized[key]) is dict and not normalized[key]:
            del normalized[key]
    return json.dumps(normalized, sort_keys=True, allow_nan=False)


def _valid_node_id(value: str) -> bool:
    return (
        bool(value)
        and value.isascii()
        and value.isprintable()
        and not any(char.isspace() for char in value)
    )


def _verify(
    contents: bytes,
    expected_node_id: str | None,
    expected_config: Mapping[str, Any],
    allow_new: bool,
) -> None:
    if len(contents) > _MAX_BYTES:
        _reject()
    new_enrollment = allow_new and expected_node_id is None and _empty(expected_config)
    if not new_enrollment and (
        expected_node_id is None or not _valid_node_id(expected_node_id)
    ):
        _reject()
    expected = _canonical(expected_config)
    state = _document(contents)
    if {"_daemon", "key", "nonce", "data"} & state.keys():
        _reject()
    # Check the wire grammar without decoding unrelated credential/prefs blobs.
    if any(
        type(value) is not str or not _BASE64.fullmatch(value)
        for value in state.values()
    ):
        _reject()
    if state and "_machinekey" not in state and "_profiles" not in state:
        _reject()
    profiles = _document(_decode(state["_profiles"])) if "_profiles" in state else {}
    current = (
        _decode(state["_current-profile"]).decode("ascii")
        if "_current-profile" in state
        else ""
    )
    selected_id: str | None = None
    selected_node_id: str | None = None
    seen_keys: set[str] = set()
    for profile_id, raw_profile in profiles.items():
        if not _PROFILE_ID.fullmatch(profile_id) or not isinstance(raw_profile, dict):
            _reject()
        profile = cast(dict[str, Any], raw_profile)
        key = profile.get("Key")
        node_id = profile.get("NodeID")
        if (
            profile.get("ID") != profile_id
            or not isinstance(key, str)
            or key != f"profile-{profile_id}"
            or key in seen_keys
            or not isinstance(node_id, str)
        ):
            _reject()
        seen_keys.add(key)
        if key == current:
            selected_id = profile_id
            selected_node_id = node_id
    if profiles or current:
        if selected_id is None:
            _reject()
    if not new_enrollment and (
        selected_id is None or selected_node_id != expected_node_id
    ):
        _reject()
    selected_config: dict[str, Any] = {}
    for key, encoded in state.items():
        if not key.startswith("_serve/"):
            continue
        profile_id = key.removeprefix("_serve/")
        if not _PROFILE_ID.fullmatch(profile_id):
            _reject()
        config = _document(_decode(encoded))
        if new_enrollment or profile_id != selected_id:
            if not _empty(config):
                _reject()
        else:
            selected_config = config
    if not new_enrollment and _canonical(selected_config) != expected:
        _reject()


def verify_saved_node_state_bytes(
    contents: bytes,
    *,
    expected_node_id: str | None,
    expected_config: Mapping[str, Any],
    allow_new: bool = False,
) -> None:
    """Validate only pinned-format routing metadata; return no decoded state."""
    try:
        _verify(contents, expected_node_id, expected_config, allow_new)
    except (ValueError, TypeError, RecursionError):
        raise SavedNodeStateError(_ERROR) from None


def _stamp(info: os.stat_result) -> tuple[int, ...]:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mode,
        info.st_uid,
        info.st_nlink,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def _assert_owner(node: TailscaleNode, ownership: ProfileOwnership) -> None:
    if node.cwd != ownership.state_dir or node.generation != ownership.generation:
        _reject()
    descriptor = ownership.duplicate_lock_fd()
    os.close(descriptor)


def _read(node: TailscaleNode) -> bytes | None:
    with ExitStack() as stack:
        root = open_state_directory(node.cwd, create=False)
        stack.callback(os.close, root)
        try:
            directory = os.open("tailscale", _DIRECTORY_FLAGS, dir_fd=root)
        except FileNotFoundError:
            return None
        stack.callback(os.close, directory)
        before_directory = os.fstat(directory)
        if (
            before_directory.st_uid != os.geteuid()
            or stat.S_IMODE(before_directory.st_mode) != 0o700
        ):
            _reject()
        try:
            descriptor = os.open(
                "tailscaled.state",
                os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
                dir_fd=directory,
            )
        except FileNotFoundError:
            return None
        stack.callback(os.close, descriptor)
        before = os.fstat(descriptor)
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_uid != os.geteuid()
            or stat.S_IMODE(before.st_mode) != 0o600
            or before.st_nlink != 1
            or before.st_size > _MAX_BYTES
        ):
            _reject()
        chunks: list[bytes] = []
        length = 0
        while chunk := os.read(descriptor, min(65536, _MAX_BYTES + 1 - length)):
            length += len(chunk)
            if length > _MAX_BYTES:
                _reject()
            chunks.append(chunk)
        after = os.fstat(descriptor)
        named = os.stat("tailscaled.state", dir_fd=directory, follow_symlinks=False)
        named_directory = os.stat("tailscale", dir_fd=root, follow_symlinks=False)
        if (
            _stamp(before) != _stamp(after)
            or _stamp(after) != _stamp(named)
            or length != before.st_size
            or (
                before_directory.st_dev,
                before_directory.st_ino,
                before_directory.st_mode,
                before_directory.st_uid,
            )
            != (
                named_directory.st_dev,
                named_directory.st_ino,
                named_directory.st_mode,
                named_directory.st_uid,
            )
        ):
            _reject()
        return b"".join(chunks)


def verify_saved_node_state(
    node: TailscaleNode,
    ownership: ProfileOwnership,
    *,
    expected_node_id: str | None,
    expected_config: Mapping[str, Any],
    allow_new: bool = False,
) -> None:
    """Check saved ingress before starting any daemon that could restore it.

    The caller excludes all live daemons across this read and subsequent spawn.
    Cooperative profile ownership does not prevent an uncooperative same-user
    process from rewriting state later; this check is not a local-compromise guard.
    """
    try:
        _assert_owner(node, ownership)
        contents = _read(node)
        _assert_owner(node, ownership)
        if contents is None:
            if not (allow_new and expected_node_id is None and _empty(expected_config)):
                _reject()
            return
        verify_saved_node_state_bytes(
            contents,
            expected_node_id=expected_node_id,
            expected_config=expected_config,
            allow_new=allow_new,
        )
    except (OSError, ValueError, TypeError, RuntimeError):
        raise SavedNodeStateError(_ERROR) from None
