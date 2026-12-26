"""Compose one admitted, already provisioned deployment without enrollment."""

import asyncio
import re
import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass, field

from pydantic import SecretStr

from moneybin.config import MoneyBinSettings, get_base_dir
from moneybin.mcp.remote.auth import CLAUDE_CALLBACK
from moneybin.mcp.remote.guardian_job import (
    GuardianRequest,
    HandoffError,
    guardian_session,
    readiness_record,
)
from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.identity_launch import identity_plans
from moneybin.mcp.remote.ingress_status import verify_ingress_status
from moneybin.mcp.remote.node_state import verify_saved_node_state
from moneybin.mcp.remote.owner_liveness import MAX_OWNER_AGE_SECONDS
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.session import ChildPlan, SessionGuardian, SessionGuardianError
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.mcp.remote.worker_launch import (
    locked_worker_ready,
    worker_guardian_factory,
)
from moneybin.services.profile_config import canonical_profile_directory
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import ProfileLaunch
from moneybin.services.remote_access.models import ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.utils.user_config import normalize_profile_name

STARTUP_TIMEOUT_SECONDS = 30
_NATIVE_CALLBACKS = (CLAUDE_CALLBACK,)


def native_request(profile: str) -> GuardianRequest:
    """Snapshot a selected profile for either caller. Admission rechecks under lock."""
    try:
        if normalize_profile_name(profile) != profile:
            raise ValueError
        home = get_base_dir()
        directory = canonical_profile_directory(home / "profiles" / profile)
        settings = MoneyBinSettings(profile=profile)
        if settings.profile != profile or settings.profile_dir != directory:
            raise ValueError
        config = settings.mcp.remote
        deployment = ProfileDeployment.model_validate({
            "profile_id": profile,
            "resource_url": config.resource_url,
            "identity_issuer": config.identity_issuer,
            "owner_subject": config.owner_subject,
            "state_dir": config.state_dir,
        })
        return GuardianRequest(
            home=home,
            spec=WorkerSpec(
                deployment=deployment,
                config=config,
                database_path=settings.database.path,
                approved_redirect_uris=_NATIVE_CALLBACKS,
            ),
        )
    except (OSError, ValueError, RuntimeError):
        raise SessionGuardianError("Remote profile is unavailable.") from None


@dataclass(frozen=True, kw_only=True)
class NativeRuntime:
    """Trusted local inputs resolved under ownership, never from the calling client."""

    recipe: NativeIdentityRecipe
    node_id: str
    encryption_key: SecretStr = field(repr=False)


@asynccontextmanager
async def native_session(
    peer: socket.socket,
    binding: str,
    resolve: Callable[[ProfileOwnership, WorkerSpec], NativeRuntime],
    *,
    startup_timeout: float,
) -> AsyncGenerator[SessionGuardian]:
    """Hold the profile's identity configuration until every child is reaped."""
    with ExitStack() as resources:

        def build(
            launch: ProfileLaunch, spec: WorkerSpec, reader: int
        ) -> SessionGuardian:
            if spec.approved_redirect_uris != _NATIVE_CALLBACKS:
                raise SessionGuardianError("Native callback policy mismatch.")
            owner = launch.owner
            runtime = resolve(owner, spec)
            ingress = runtime.recipe.ingress
            if (
                ingress.deployment != spec.deployment
                or ingress.generation != owner.generation
            ):
                raise SessionGuardianError("Native deployment mismatch.")

            def preflight() -> None:
                verify_saved_node_state(
                    ingress.node,
                    owner,
                    expected_node_id=runtime.node_id,
                    expected_config=ingress.expected_serve_config(),
                )
                if owner.endpoint_path("tailscale.sock") != ingress.local_api_socket:
                    raise SessionGuardianError("Private node endpoint mismatch.")

            preflight()
            worker_paths = (
                owner.backend_path("mcp.sock"),
                owner.backend_path("control.sock"),
            )
            companions = resources.enter_context(
                identity_plans(owner, runtime.recipe, runtime.encryption_key)
            )

            def before_ingress() -> None:
                # A borrowed worker cannot clean the primary owner's endpoints.
                for path in worker_paths:
                    owner.record_socket(path)
                for name in ("identity.sock", "pocket.sock"):
                    owner.record_socket(owner.state_dir / name)
                # Saved routes can become public as soon as the daemon starts.
                preflight()

            async def healthy(child: OwnedProcess) -> None:
                while True:
                    child.check_running()
                    try:
                        owner.record_socket(ingress.local_api_socket)
                        return
                    except FileNotFoundError:
                        await asyncio.sleep(0.05)

            async def readback() -> None:
                await verify_ingress_status(ingress, expected_node_id=runtime.node_id)
                if not await locked_worker_ready(
                    RemoteOperatorClient(spec.deployment), owner, spec
                ):
                    raise SessionGuardianError("Remote worker lost readiness.")
                owner.record_socket(ingress.local_api_socket)

            async def invalidate() -> None:
                result = await RemoteOperatorClient(spec.deployment).lock()
                if result.get("locked") is not True:
                    raise SessionGuardianError("Remote lock was not confirmed.")

            factory = worker_guardian_factory(
                companions=companions,
                ingress=ChildPlan(
                    executable=ingress.daemon_path,
                    arguments=ingress.daemon_argv[1:],
                    cwd=ingress.cwd,
                    healthy=healthy,
                    before_start=before_ingress,
                ),
                ingress_probe=readback,
                invalidate=invalidate,
            )
            return factory(launch, spec, reader)

        async with guardian_session(
            peer, binding, build, startup_timeout=startup_timeout
        ) as guardian:
            yield guardian


async def serve_guardian(
    peer: socket.socket,
    binding: str,
    resolve: Callable[[ProfileOwnership, WorkerSpec], NativeRuntime],
    *,
    startup_timeout: float,
) -> None:
    """Acknowledge only a fully verified deployment and supervise it until exit."""
    with peer:
        async with native_session(
            peer.dup(), binding, resolve, startup_timeout=startup_timeout
        ) as guardian:
            if not guardian.running:
                raise HandoffError("Guardian stopped during startup.")
            try:
                peer.setblocking(False)
                async with asyncio.timeout(startup_timeout):
                    await asyncio.get_running_loop().sock_sendall(
                        peer, readiness_record(binding, guardian.generation)
                    )
                peer.shutdown(socket.SHUT_WR)
            except OSError:
                raise HandoffError(
                    "Guardian readiness could not be delivered."
                ) from None
            peer.close()
            await guardian.wait_closed()


async def run_guardian(
    endpoint: str,
    binding: str,
    resolve: Callable[[ProfileOwnership, WorkerSpec], NativeRuntime],
) -> None:
    """Accept only the private rendezvous and request digest from the job."""
    if not re.fullmatch(
        r"/private/tmp/mbjob-[a-z0-9_]+/session\.sock", endpoint
    ) or not re.fullmatch(r"[a-f0-9]{64}", binding):
        raise ValueError("Invalid guardian rendezvous.")
    peer = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        peer.settimeout(MAX_OWNER_AGE_SECONDS)
        peer.connect(endpoint)
        await serve_guardian(
            peer, binding, resolve, startup_timeout=STARTUP_TIMEOUT_SECONDS
        )
    finally:
        peer.close()
