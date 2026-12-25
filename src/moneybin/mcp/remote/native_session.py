"""Compose one admitted, already provisioned deployment without enrollment."""

import asyncio
import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass, field

from pydantic import SecretStr

from moneybin.mcp.remote.guardian_job import (
    HandoffError,
    guardian_session,
    readiness_record,
)
from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.identity_launch import identity_plans
from moneybin.mcp.remote.ingress_status import verify_ingress_status
from moneybin.mcp.remote.node_state import verify_saved_node_state
from moneybin.mcp.remote.processes import OwnedProcess
from moneybin.mcp.remote.session import ChildPlan, SessionGuardian, SessionGuardianError
from moneybin.mcp.remote.worker import WorkerSpec
from moneybin.mcp.remote.worker_launch import worker_guardian_factory
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.launch_gate import ProfileLaunch
from moneybin.services.remote_access.supervisor import ProfileOwnership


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
