"""Profile-wide withdrawal shared by financial commands and MCP."""

from __future__ import annotations

from moneybin import error_codes
from moneybin.config import RemoteMCPConfig
from moneybin.errors import UserError
from moneybin.privacy.revocation import RemoteWithdrawalReceipt
from moneybin.secrets import SecretStore
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.state import RemoteStateStore
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.utils.user_config import normalize_profile_name

_CONTROL_NAME = "control.sock"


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


async def _withdraw_live(deployment: ProfileDeployment) -> bool:
    """Share the bounded deployment-bound client while preserving exact receipt terms."""
    result = await RemoteOperatorClient(deployment).revoke()
    return result == {
        "withdrawn": True,
        "deployment_digest": deployment.identity_digest,
    }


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
