"""Explicit grant revocation and profile-wide privacy withdrawal."""

from __future__ import annotations

from pydantic import JsonValue

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig, get_base_dir
from moneybin.errors import UserError
from moneybin.privacy.revocation import RemoteWithdrawalReceipt
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.control import LocalControlError, RevokeRequest
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import (
    ProfileLifetimeFence,
    ProfileOwnership,
)
from moneybin.utils.user_config import normalize_profile_name

_CONTROL_NAME = "control.sock"
_ERROR = "Local remote revocation could not be verified."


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


async def _withdraw_live(
    deployment: ProfileDeployment, grant_id: str | None = None
) -> bool:
    """Share the bounded deployment-bound client while preserving exact receipt terms."""
    result = await RemoteOperatorClient(deployment).revoke(grant_id)
    return (
        set(result) == {"withdrawn", "deployment_digest"}
        and result["withdrawn"] is True
        and result["deployment_digest"] == deployment.identity_digest
    )


async def revoke_remote_access(
    profile: str, config: RemoteMCPConfig, *, grant_id: str | None = None
) -> dict[str, JsonValue]:
    """Revoke exact grants through live IPC or exclusively owned existing authority."""
    try:
        request = RevokeRequest(grant_id=grant_id)
        if request.grant_id is not None and (
            not request.grant_id.strip() or not request.grant_id.isprintable()
        ):
            raise LocalControlError(_ERROR)
        if normalize_profile_name(profile) != profile:
            raise LocalControlError(_ERROR)
        deployment = ProfileDeployment.model_validate({
            "profile_id": profile,
            "resource_url": config.resource_url,
            "identity_issuer": config.identity_issuer,
            "owner_subject": config.owner_subject,
            "state_dir": config.state_dir,
        })
        if _has_control_socket(deployment):
            if not await _withdraw_live(deployment, request.grant_id):
                raise LocalControlError(_ERROR)
        else:
            with (
                ProfileLifetimeFence(get_base_dir() / "profiles" / profile),
                ProfileOwnership(deployment.state_dir, create=False),
            ):
                if _has_control_socket(deployment):
                    raise LocalControlError(_ERROR)
                store = await RemoteStateStore.open(
                    deployment,
                    SecretStore.for_remote(profile),
                    max_size_bytes=config.max_auth_storage_bytes,
                )
                try:
                    await store.revoke(request.grant_id)
                finally:
                    await store.close()
        return {"withdrawn": True, "deployment_digest": deployment.identity_digest}
    except Exception:
        raise LocalControlError(_ERROR) from None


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
            profile_dir = get_base_dir() / "profiles" / profile
            if profile_dir.parent.exists():
                with ProfileLifetimeFence(profile_dir):
                    pass
            return RemoteWithdrawalReceipt(profile=profile, withdrawn=False)
        if resource is None or issuer is None or subject is None or state_dir is None:
            raise RemoteWithdrawalError()
        await revoke_remote_access(profile, config)
        return RemoteWithdrawalReceipt(profile=profile, withdrawn=True)
    except Exception:
        raise RemoteWithdrawalError() from None
