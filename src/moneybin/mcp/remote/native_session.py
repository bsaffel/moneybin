"""Compose one admitted, already provisioned deployment without enrollment."""

import asyncio
import hashlib
import os
import re
import signal
import socket
import stat
import sys
from collections.abc import AsyncGenerator, Callable
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass, field
from pathlib import Path

from pydantic import SecretStr

from moneybin.config import MoneyBinSettings, get_base_dir
from moneybin.mcp.remote import release_pins
from moneybin.mcp.remote.auth import CLAUDE_CALLBACK
from moneybin.mcp.remote.guardian_job import (
    GuardianRequest,
    HandoffError,
    guardian_session,
    readiness_record,
)
from moneybin.mcp.remote.identity import NativeIdentityRecipe
from moneybin.mcp.remote.identity_launch import identity_plans
from moneybin.mcp.remote.ingress import TailscaleIngress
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
from moneybin.secrets import SecretStore
from moneybin.services.profile_config import canonical_profile_directory
from moneybin.services.remote_access.control_client import RemoteOperatorClient
from moneybin.services.remote_access.enrollment import EnrollmentError, read_enrollment
from moneybin.services.remote_access.launch_gate import (
    ProfileLaunch,
    process_launch_fields,
)
from moneybin.services.remote_access.models import ProfileBootstrap, ProfileDeployment
from moneybin.services.remote_access.supervisor import ProfileOwnership
from moneybin.utils.user_config import normalize_profile_name

STARTUP_TIMEOUT_SECONDS = 30
_NATIVE_CALLBACKS = (CLAUDE_CALLBACK,)


# Missing entries disable startup.
COMPANION_NAMES = ("tailscale", "tailscaled", "pocket-id", "caddy")
COMPANION_SHA256 = release_pins.COMPANION_SHA256
POCKET_ASSETS = release_pins.POCKET_ASSETS


def verified_executable(directory: Path, name: str, digest: str | None) -> Path:
    """Check a fixed release-local executable without consulting the environment."""
    binary = directory / name
    try:
        mode = directory.lstat().st_mode
        if (
            not digest
            or not stat.S_ISDIR(mode)
            or mode & 0o022
            or name not in (*COMPANION_NAMES, "moneybin-guardian")
        ):
            raise ValueError
        with os.fdopen(
            os.open(binary, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
        ) as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or not info.st_size
                or info.st_mode & (stat.S_ISUID | stat.S_ISGID | 0o022)
                or not os.access(binary, os.X_OK)
                or hashlib.file_digest(stream, "sha256").hexdigest() != digest
                or not os.path.samestat(info, binary.lstat())
            ):
                raise ValueError
    except (ValueError, OSError):
        raise HandoffError("Verified MoneyBin executable is unavailable.") from None
    return binary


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
                launch_fields=process_launch_fields(),
            ),
        )
    except (OSError, ValueError, RuntimeError):
        raise SessionGuardianError("Remote profile is unavailable.") from None


@dataclass(frozen=True, kw_only=True)
class NativeRuntime:
    """Trusted local inputs resolved under ownership, never from the calling client."""

    recipe: NativeIdentityRecipe
    node_id: str = field(repr=False)
    encryption_key: SecretStr = field(repr=False)

    @classmethod
    def from_enrollment(
        cls, owner: ProfileOwnership, recipe: NativeIdentityRecipe, client_id: str
    ) -> "NativeRuntime":
        """Resolve local private inputs after admission, never from caller arguments."""
        deployment = recipe.ingress.deployment
        owner.require_cleanup_ownership()
        if (
            not isinstance(deployment, ProfileDeployment)
            or owner.state_dir != deployment.state_dir
            or recipe.ingress.generation != owner.generation
            or owner.profile_dir
            != canonical_profile_directory(
                get_base_dir() / "profiles" / deployment.profile_id
            )
        ):
            raise EnrollmentError("Remote enrollment ownership mismatch.")
        record = read_enrollment(
            SecretStore.for_remote(deployment.profile_id), deployment, client_id
        )
        owner.require_cleanup_ownership()
        return cls(
            recipe=recipe, node_id=record.node_id, encryption_key=record.encryption_key
        )


def verified_companion(name: str) -> Path:
    """Verify one expected binary using only the installed release pins."""
    return verified_executable(
        Path(__file__).resolve().parent / "native", name, COMPANION_SHA256.get(name)
    )


def verified_recipe(
    owner: ProfileOwnership, deployment: ProfileBootstrap | ProfileDeployment
) -> NativeIdentityRecipe:
    """Use the same pinned programs and asset inventory for setup and startup."""
    owner.require_cleanup_ownership()
    binaries = {name: verified_companion(name) for name in COMPANION_NAMES}
    NativeIdentityRecipe.validate_assets(POCKET_ASSETS)
    ingress = TailscaleIngress(
        deployment=deployment,
        generation=owner.generation,
        cli_path=binaries["tailscale"],
        daemon_path=binaries["tailscaled"],
    )
    # Pocket ID binds its own embedded actor socket. Never share an inherited
    # descriptor or fall back to an externally reachable address.
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as actor:
        actor.bind(("127.0.0.1", 0))
        port = actor.getsockname()[1]
    return NativeIdentityRecipe(
        ingress=ingress,
        pocket_path=binaries["pocket-id"],
        caddy_path=binaries["caddy"],
        actor_port=port,
        static_assets=POCKET_ASSETS,
    )


def resolve_runtime(owner: ProfileOwnership, spec: WorkerSpec) -> NativeRuntime:
    """Resolve pinned release assets and the admitted profile's enrollment."""
    client_id = spec.config.upstream_client_id
    if not client_id:
        raise HandoffError("Verified runtime inputs are unavailable.")
    recipe = verified_recipe(owner, spec.deployment)
    return NativeRuntime.from_enrollment(owner, recipe, client_id)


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
    resolve: Callable[[ProfileOwnership, WorkerSpec], NativeRuntime] = resolve_runtime,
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


def main() -> int:
    """Isolated guardian entry for the bundled launcher. Never emit provider errors."""
    if not sys.flags.isolated or len(sys.argv) != 3:
        return 1

    async def supervise() -> None:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task()
        if current is None:
            raise HandoffError("No guardian task.")
        previous = signal.getsignal(signal.SIGTERM)
        stopping = False

        def stop() -> None:
            nonlocal stopping
            if not stopping:
                stopping = True
                current.cancel()

        loop.add_signal_handler(signal.SIGTERM, stop)
        try:
            await run_guardian(sys.argv[1], sys.argv[2])
        except asyncio.CancelledError:
            if not stopping:
                raise
        finally:
            loop.remove_signal_handler(signal.SIGTERM)
            signal.signal(signal.SIGTERM, previous)

    try:
        asyncio.run(supervise())
    except (Exception, asyncio.CancelledError, KeyboardInterrupt):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
