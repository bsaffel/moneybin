"""Stop one explicit profile and verify durable remote disable under ownership."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from contextlib import ExitStack
from copy import deepcopy
from typing import Literal, cast

from pydantic import BaseModel, ConfigDict

from moneybin import error_codes
from moneybin.config import MoneyBinSettings, get_base_dir, profile_settings_with_yaml
from moneybin.errors import UserError
from moneybin.services.profile_config import async_profile_config_transaction
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import (
    ProfileLifetimeFence,
    ProfileOwnership,
    ProfileOwnershipError,
)
from moneybin.utils.user_config import normalize_profile_name

logger = logging.getLogger(__name__)


class RemoteDisableReceipt(BaseModel):
    """Only verified facts about the selected profile's disable operation."""

    model_config = ConfigDict(frozen=True)

    profile: str
    stopped_verified: bool = False
    persisted_disabled_verified: bool = False
    effective_disabled_verified: bool = False


class RemoteDisableError(UserError):
    """Keep shutdown and persistence uncertainty distinct for the operator."""

    def __init__(
        self,
        *,
        stage: Literal["preflight", "shutdown", "persistence"],
        receipt: RemoteDisableReceipt,
    ) -> None:
        """Carry verified partial results without exposing configuration contents."""
        messages = {
            "preflight": "Remote disable preflight failed; the profile was not stopped or changed.",
            "shutdown": "Remote shutdown could not be verified; configuration was not changed.",
            "persistence": "Remote shutdown was verified, but durable disable could not be fully verified.",
        }
        self.stage = stage
        self.receipt = receipt
        super().__init__(
            messages[stage],
            code=error_codes.INFRA_SETUP_REQUIRED,
            hint="Inspect this profile's remote configuration and retry disable before restarting remote access.",
            details={"stage": stage, **receipt.model_dump(mode="json")},
        )


def _deployment(settings: MoneyBinSettings) -> ProfileDeployment | None:
    remote = settings.mcp.remote
    resource, issuer, subject, directory = (
        remote.resource_url,
        remote.identity_issuer,
        remote.owner_subject,
        remote.state_dir,
    )
    if (
        resource is None
        and issuer is None
        and subject is None
        and directory is None
        and remote.upstream_client_id is None
    ):
        return None
    if resource is None or issuer is None or subject is None or directory is None:
        raise ValueError("Remote deployment is incomplete.")
    return ProfileDeployment(
        profile_id=settings.profile,
        resource_url=resource,
        identity_issuer=issuer,
        owner_subject=subject,
        state_dir=directory,
    )


def _remote_document(document: dict[str, object]) -> dict[str, object]:
    mcp = document.get("mcp", {})
    if not isinstance(mcp, dict):
        raise ValueError("Remote configuration must be a mapping.")
    remote = cast(dict[str, object], mcp).get("remote", {})
    if not isinstance(remote, dict):
        raise ValueError("Remote configuration must be a mapping.")
    return cast(dict[str, object], remote)


async def disable_remote_access(profile: str) -> RemoteDisableReceipt:
    """Serialize preflight, process quiescence, persistence and fresh verification."""
    receipt = RemoteDisableReceipt(profile="")
    stage: Literal["preflight", "shutdown", "persistence"] = "preflight"
    try:
        normalized = normalize_profile_name(profile)
        receipt = RemoteDisableReceipt(profile=normalized)
        directory = get_base_dir() / "profiles" / normalized
        async with async_profile_config_transaction(directory) as transaction:
            with ExitStack() as owners:
                if not (directory / "config.yaml").exists():
                    raise ValueError("The explicit profile is not registered.")
                document = transaction.read()
                current = MoneyBinSettings(profile=normalized)
                transaction.require_profile(current.profile_dir)
                deployment = _deployment(current)
                candidate = deepcopy(document)
                mcp = candidate.setdefault("mcp", {})
                if not isinstance(mcp, dict):
                    raise ValueError("Remote configuration must be a mapping.")
                remote = cast(dict[str, object], mcp).setdefault("remote", {})
                if not isinstance(remote, dict):
                    raise ValueError("Remote configuration must be a mapping.")
                cast(dict[str, object], remote)["enabled"] = False
                effective = profile_settings_with_yaml(normalized, candidate)
                transaction.require_profile(effective.profile_dir)
                if (
                    effective.profile != normalized
                    or effective.mcp.remote.enabled
                    or _deployment(effective) != deployment
                ):
                    raise ValueError("Remote disable is overridden by configuration.")
                stage = "shutdown"
                if deployment is not None:
                    try:
                        await RemoteOperatorClient(deployment).stop()
                    except Exception:
                        # An unavailable control endpoint is safe only after exclusive
                        # process ownership independently proves quiescence.
                        logger.debug(
                            "Remote stop unavailable; checking exclusive process ownership."
                        )
                deadline = time.monotonic() + current.mcp.remote.stop_grace_seconds
                acquisitions: list[
                    Callable[[], ProfileLifetimeFence | ProfileOwnership]
                ] = [lambda: ProfileLifetimeFence(directory)]
                if deployment is not None:
                    acquisitions.append(lambda: ProfileOwnership(deployment.state_dir))
                for acquire in acquisitions:
                    while True:
                        try:
                            ownership = acquire()
                            break
                        except ProfileOwnershipError:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0:
                                raise RemoteDisableError(
                                    stage=stage, receipt=receipt
                                ) from None
                            await asyncio.sleep(min(0.025, remaining))
                    owners.enter_context(ownership)
                receipt = receipt.model_copy(update={"stopped_verified": True})
                stage = "persistence"
                replace_failed = False
                try:
                    transaction.replace(candidate)
                except Exception:
                    replace_failed = True
                try:
                    persisted = transaction.read()
                    receipt = receipt.model_copy(
                        update={
                            "persisted_disabled_verified": not replace_failed
                            and _remote_document(persisted).get("enabled") is False
                        }
                    )
                except Exception:
                    logger.debug(
                        "Remote disable persisted readback could not be verified."
                    )
                try:
                    verified = MoneyBinSettings(profile=normalized)
                    transaction.require_profile(verified.profile_dir)
                    receipt = receipt.model_copy(
                        update={
                            "effective_disabled_verified": (
                                verified.profile == normalized
                                and not verified.mcp.remote.enabled
                                and _deployment(verified) == deployment
                            )
                        }
                    )
                except Exception:
                    logger.debug(
                        "Remote disable effective readback could not be verified."
                    )
                if (
                    replace_failed
                    or not receipt.persisted_disabled_verified
                    or not receipt.effective_disabled_verified
                ):
                    raise RemoteDisableError(stage=stage, receipt=receipt)
        return receipt
    except RemoteDisableError:
        raise
    except Exception:
        raise RemoteDisableError(stage=stage, receipt=receipt) from None
