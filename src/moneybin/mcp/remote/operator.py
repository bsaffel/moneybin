"""Local profile-wide withdrawal, before any financial database is opened."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
from pathlib import Path

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig
from moneybin.errors import UserError
from moneybin.mcp.remote.authority import RemoteAuthority
from moneybin.mcp.remote.control import (
    ControlHandler,
    ControlRequest,
    LocalControlError,
    RevokeRequest,
    request_control,
)
from moneybin.mcp.remote.models import ProfileDeployment
from moneybin.mcp.remote.state import RemoteStateStore
from moneybin.mcp.remote.supervisor import ProfileOwnership, validate_state_directory
from moneybin.privacy.revocation import RemoteWithdrawalReceipt
from moneybin.secrets import SecretStore
from moneybin.utils.user_config import normalize_profile_name

_CONTROL_NAME = "control.sock"
_DEADLINE_SECONDS = 5
_MAX_REPLY_BYTES = 16384


class RemoteWithdrawalError(UserError):
    """A ledger mutation must not claim unverified remote withdrawal."""

    def __init__(self) -> None:
        """Use a fixed local message without exposing auth state or paths."""
        super().__init__(
            "Remote access withdrawal could not be verified; the consent ledger was not changed.",
            code=error_codes.INFRA_SETUP_REQUIRED,
            hint="Inspect this profile's local remote-access session before retrying.",
        )


def _has_control_socket(deployment: ProfileDeployment) -> bool:
    try:
        (deployment.state_dir / _CONTROL_NAME).lstat()
    except FileNotFoundError:
        return False
    return True


def _validate_control_socket(deployment: ProfileDeployment) -> None:
    validate_state_directory(deployment.state_dir)
    info = (deployment.state_dir / _CONTROL_NAME).lstat()
    if (
        not stat.S_ISSOCK(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise RemoteWithdrawalError()


async def _withdraw_live(deployment: ProfileDeployment) -> bool:
    """Use a short relative UDS path without changing the caller's cwd.

    Darwin limits Unix socket paths to 104 bytes. A bounded helper uses the
    already validated profile directory as cwd; IPC still verifies peer UID.
    """
    _validate_control_socket(deployment)
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "moneybin.mcp.remote.operator",
        "--withdraw-session",
        deployment.identity_digest,
        cwd=deployment.state_dir,
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
        close_fds=True,
    )
    try:
        async with asyncio.timeout(_DEADLINE_SECONDS):
            if process.stdout is None:
                return False
            response = await process.stdout.read(_MAX_REPLY_BYTES + 1)
            if len(response) > _MAX_REPLY_BYTES:
                return False
            if await process.wait() != 0:
                return False
        payload = json.loads(response)
        return payload == {
            "withdrawn": True,
            "deployment_digest": deployment.identity_digest,
        }
    finally:
        if process.returncode is None:
            process.kill()
        await process.wait()


async def withdraw_remote_access(
    profile: str, config: RemoteMCPConfig
) -> RemoteWithdrawalReceipt:
    """Withdraw all grants through the live owner or exclusively owned storage.

    Disabling a configured deployment does not bypass withdrawal. This function
    never initializes auth storage, creates keys, or opens the financial DB.
    """
    try:
        if normalize_profile_name(profile) != profile:
            raise RemoteWithdrawalError()
        resource = config.resource_url
        issuer = config.identity_issuer
        subject = config.owner_subject
        state_dir = config.state_dir
        fields = (resource, issuer, subject, state_dir)
        if all(value is None for value in fields):
            return RemoteWithdrawalReceipt(profile=profile, withdrawn=False)
        if resource is None or issuer is None or subject is None or state_dir is None:
            raise RemoteWithdrawalError()
        deployment = ProfileDeployment(
            profile_id=profile,
            resource_url=resource,
            identity_issuer=issuer,
            owner_subject=subject,
            state_dir=state_dir,
        )
        if _has_control_socket(deployment):
            if not await _withdraw_live(deployment):
                raise RemoteWithdrawalError()
        else:
            with ProfileOwnership(deployment.state_dir):
                store = await RemoteStateStore.open(
                    deployment,
                    SecretStore.for_remote(profile),
                    max_size_bytes=config.max_auth_storage_bytes,
                )
                try:
                    await store.revoke(None)
                finally:
                    await store.close()
        return RemoteWithdrawalReceipt(profile=profile, withdrawn=True)
    except Exception:
        raise RemoteWithdrawalError() from None


def make_withdrawal_handler(
    deployment: ProfileDeployment, authority: RemoteAuthority
) -> ControlHandler:
    """Pin control identity before any durable withdrawal or live drain."""
    from pydantic import JsonValue

    if authority.deployment != deployment:
        raise LocalControlError("Local authority identity does not match.")

    async def handle(request: ControlRequest) -> dict[str, JsonValue]:
        if (
            not isinstance(request, RevokeRequest)
            or request.deployment_digest != deployment.identity_digest
        ):
            raise LocalControlError("Local authority identity does not match.")
        await authority.revoke(request.grant_id)
        return {"withdrawn": True, "deployment_digest": deployment.identity_digest}

    return handle


async def _withdraw_session(deployment_digest: str) -> None:
    reply = await request_control(
        Path(_CONTROL_NAME),
        RevokeRequest(grant_id=None, deployment_digest=deployment_digest),
    )
    result = reply.result
    acknowledged = (
        reply.ok
        and result is not None
        and result.get("withdrawn") is True
        and result.get("deployment_digest") == deployment_digest
    )
    sys.stdout.write(
        json.dumps({
            "withdrawn": bool(acknowledged),
            "deployment_digest": deployment_digest,
        })
    )


if __name__ == "__main__":
    if len(sys.argv) != 3 or sys.argv[1] != "--withdraw-session":
        raise SystemExit(2)
    try:
        asyncio.run(_withdraw_session(sys.argv[2]))
    except Exception:
        raise SystemExit(1) from None
