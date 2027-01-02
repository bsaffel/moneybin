"""Add private node preparation and publication to the shared setup flow."""

from collections.abc import Awaitable, Callable

from moneybin.config import MoneyBinSettings
from moneybin.mcp.remote.private_setup import PrivateSetup
from moneybin.mcp.remote.setup_ingress import NodeSession
from moneybin.secrets import (
    REMOTE_MCP_ENROLLMENT,
    SecretNotFoundError,
    SecretStorageUnavailableError,
    SecretUnavailableError,
)
from moneybin.services.assistant_setup.connection import (
    ConnectionAttempt,
    GuidedStepError,
    Readiness,
    StalePreflightError,
)
from moneybin.services.assistant_setup.guided_setup import (
    ActivityReader,
    DeploymentSetup,
)
from moneybin.services.remote_access.models import ProfileDeployment


class GuidedSetupAdapter(DeploymentSetup):
    """Bind private setup to its node session when provisioning is requested."""

    def __init__(
        self,
        intent: PrivateSetup | ProfileDeployment,
        *,
        node: NodeSession | None = None,
        readiness: Callable[[ProfileDeployment], Awaitable[Readiness]],
        activity: ActivityReader,
        financial_changes: bool = False,
    ) -> None:
        """Bind every control operation to the reviewed deployment."""
        if isinstance(intent, PrivateSetup):
            if node is None:
                raise ValueError("Private preparation requires a node session.")
            self._private = (intent, node)
            deployment = intent.bootstrap.finalize(
                owner_subject=intent.owner_spec.owner_id
            )
        else:
            self._private = None
            deployment = intent
        super().__init__(
            deployment,
            readiness=readiness,
            activity=activity,
            financial_changes=financial_changes,
        )

    def _check_configuration(self, settings: MoneyBinSettings) -> None:
        if self._private is None:
            return super()._check_configuration(settings)
        intent, _ = self._private
        config = settings.mcp.remote
        if settings.profile_dir.resolve() != intent.directory or (
            config.enabled and config.upstream_client_id != intent.client_id
        ):
            raise StalePreflightError

    async def prepare(self, binding: ConnectionAttempt) -> None:
        """Resume a saved enrollment through the journal without repeating node setup."""
        if binding != self._binding or not self._owned or self._private is None:
            raise GuidedStepError
        intent, node = self._private
        try:
            intent.store.get_remote_key(REMOTE_MCP_ENROLLMENT, profile=binding.profile)
        except (SecretUnavailableError, SecretStorageUnavailableError):
            raise RuntimeError("Private setup is unavailable.") from None
        except SecretNotFoundError:
            await intent.prepare_node(node)
        await intent.provision()

    async def publish(self, binding: ConnectionAttempt, address: str) -> None:
        """PrivateSetup verifies the passkey again before enabling the exact address."""
        if binding != self._binding or not self._owned or self._private is None:
            raise GuidedStepError
        intent, node = self._private
        await intent.publish(node, profile=binding.profile, address=address)
