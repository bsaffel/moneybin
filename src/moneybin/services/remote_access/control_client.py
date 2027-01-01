"""Deployment-bound private operator IPC through one disposable helper."""

from __future__ import annotations

import asyncio
import io
import os
import stat
import sys
from pathlib import Path

from pydantic import JsonValue, TypeAdapter, ValidationError

from moneybin.privacy.authorization import VerifiedConnection
from moneybin.services.remote_access.control import (
    CONTROL_DEADLINE_SECONDS,
    CONTROL_MAX_BYTES,
    ApproveRequest,
    BeginPairingRequest,
    CancelPairingRequest,
    ClientActivity,
    ClientActivityRequest,
    ConnectionsRequest,
    ControlReply,
    ControlRequest,
    LocalControlError,
    LockRequest,
    ResumeRequest,
    ReviewReceiptRequest,
    RevokeRequest,
    StatusRequest,
    StopRequest,
    UnlockRequest,
    _encode,  # pyright: ignore[reportPrivateUsage]  # share the bounded wire codec
    _validate_json,  # pyright: ignore[reportPrivateUsage]  # share strict JSON validation
    request_control,
    valid_pairing_value,
)
from moneybin.services.remote_access.models import (
    CONNECTION_PAGE_MAX_ITEMS,
    ConnectionPage,
    GrantApproval,
    ProfileDeployment,
)
from moneybin.services.remote_access.supervisor import validate_state_directory

_CONTROL_NAME = "control.sock"
_REQUEST_ADAPTER = TypeAdapter[ControlRequest](ControlRequest)


def _validate_endpoint(state_dir: Path) -> None:
    validate_state_directory(state_dir)
    info = (state_dir / _CONTROL_NAME).lstat()
    if (
        not stat.S_ISSOCK(info.st_mode)
        or info.st_uid != os.geteuid()
        or stat.S_IMODE(info.st_mode) != 0o600
    ):
        raise LocalControlError("Local control is unavailable.")


async def _reap(
    process: asyncio.subprocess.Process, stdout: asyncio.ReadTransport | None
) -> None:
    if process.returncode is None:
        try:
            process.kill()
        except ProcessLookupError:
            pass
    # A paused reader or a descendant holding stdout must not delay helper reap.
    if stdout is not None:
        stdout.close()
    if process.stdin is not None:
        process.stdin.close()
    await process.wait()


async def _finish(task: asyncio.Task[None]) -> None:
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
    task.result()
    if cancelled:
        raise asyncio.CancelledError


async def _exchange(state_dir: Path, payload: bytes) -> ControlReply:
    process: asyncio.subprocess.Process | None = None
    starting: asyncio.Task[asyncio.subprocess.Process] | None = None
    stdout_transport: asyncio.ReadTransport | None = None
    stdout_file: io.FileIO | None = None
    stdout_write: int | None = None
    try:
        async with asyncio.timeout(CONTROL_DEADLINE_SECONDS):
            _validate_endpoint(state_dir)
            read_descriptor, stdout_write = os.pipe()
            stdout_file = io.FileIO(read_descriptor, mode="rb", closefd=True)
            stdout = asyncio.StreamReader(limit=CONTROL_MAX_BYTES)
            protocol = asyncio.StreamReaderProtocol(stdout)
            stdout_transport, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: protocol, stdout_file
            )
            starting = asyncio.create_task(
                asyncio.create_subprocess_exec(
                    sys.executable,
                    "-I",
                    "-m",
                    "moneybin.services.remote_access.control_client",
                    cwd=state_dir,
                    env={},
                    stdin=asyncio.subprocess.PIPE,
                    stdout=stdout_write,
                    stderr=asyncio.subprocess.DEVNULL,
                    close_fds=True,
                    limit=CONTROL_MAX_BYTES,
                )
            )
            # Preserve the startup task so cleanup can cancel and drain its transport.
            active = await asyncio.shield(starting)
            process = active
            os.close(stdout_write)
            stdout_write = None
            if active.stdin is None:
                raise LocalControlError("Local control is unavailable.")
            active.stdin.write(payload)
            await active.stdin.drain()
            active.stdin.close()
            response = bytearray()
            while True:
                chunk = await stdout.read(CONTROL_MAX_BYTES + 1 - len(response))
                if not chunk:
                    break
                response.extend(chunk)
                if len(response) > CONTROL_MAX_BYTES:
                    raise LocalControlError("Local control is unavailable.")
            if await active.wait() != 0:
                raise LocalControlError("Local control is unavailable.")
            data = bytes(response)
            _validate_json(data)
            return ControlReply.model_validate_json(data, strict=True)
    except asyncio.CancelledError:
        raise
    except Exception:
        raise LocalControlError("Local control is unavailable.") from None
    finally:

        async def cleanup() -> None:
            nonlocal process
            try:
                if process is None and starting is not None:
                    # asyncio owns and reaps a subprocess cancelled during startup.
                    if not starting.done():
                        starting.cancel()
                    try:
                        process = await starting
                    except (Exception, asyncio.CancelledError):
                        return
                if process is not None:
                    await _reap(process, stdout_transport)
            finally:
                if stdout_write is not None:
                    os.close(stdout_write)
                if stdout_transport is not None:
                    stdout_transport.close()
                if stdout_file is not None:
                    stdout_file.close()

        await _finish(asyncio.create_task(cleanup()))


class RemoteOperatorClient:
    """Pin every command and acknowledgement to one exact deployment."""

    def __init__(self, deployment: ProfileDeployment) -> None:
        """Use only the supplied deployment; never load an ambient profile."""
        self._deployment = deployment

    async def request(self, request: ControlRequest) -> dict[str, JsonValue]:
        """Return only a successful, matching acknowledgement; never quiescence."""
        digest = self._deployment.identity_digest
        if request.deployment_digest not in (None, digest):
            raise LocalControlError("Local authority identity does not match.")
        try:
            bound = request.model_copy(update={"deployment_digest": digest})
            reply = await _exchange(self._deployment.state_dir, _encode(bound))
            if (
                not reply.ok
                or reply.result is None
                or reply.result.get("deployment_digest") != digest
            ):
                raise LocalControlError("Local control is unavailable.")
            return reply.result
        except asyncio.CancelledError:
            raise
        except Exception:
            raise LocalControlError("Local control is unavailable.") from None

    async def status(self) -> dict[str, JsonValue]:
        """Read operational status without opening the financial database."""
        return await self.request(StatusRequest())

    async def connections(
        self, *, limit: int = CONNECTION_PAGE_MAX_ITEMS, after: str | None = None
    ) -> ConnectionPage:
        """Read a bounded page of verified recipients and complete owner terms."""
        result = await self.request(ConnectionsRequest(limit=limit, after=after))
        result = {
            key: value for key, value in result.items() if key != "deployment_digest"
        }
        try:
            return ConnectionPage.model_validate(result)
        except ValueError:
            raise LocalControlError("Connection catalog is unavailable.") from None

    async def client_activity(
        self, connection: VerifiedConnection, *, expected_generation: str
    ) -> ClientActivity | None:
        """Read evidence for the exact recipient and worker, without querying reports."""
        result = await self.request(
            ClientActivityRequest(
                connection=connection, expected_generation=expected_generation
            )
        )
        if (
            set(result) != {"deployment_digest", "generation", "activity"}
            or result["generation"] != expected_generation
            or connection.issuer != self._deployment.identity_issuer
            or connection.subject != self._deployment.owner_subject
            or connection.resource != self._deployment.resource_url
        ):
            raise LocalControlError("Invalid client activity.")
        if result["activity"] is None:
            return None
        try:
            activity = ClientActivity.model_validate(result["activity"])
        except ValidationError:
            raise LocalControlError("Invalid client activity.") from None
        if activity.approval.connection != connection:
            raise LocalControlError("Invalid client activity.")
        return activity

    async def begin_pairing(self, *, attempt: str, generation: str, origin: str) -> str:
        """Obtain a single-use proof from the selected worker."""
        result = await self.request(
            BeginPairingRequest(
                attempt=attempt, expected_generation=generation, origin=origin
            )
        )
        proof = result.get("proof")
        if (
            set(result) != {"deployment_digest", "generation", "proof"}
            or result["generation"] != generation
            or not valid_pairing_value(proof)
        ):
            raise LocalControlError("Invalid pairing acknowledgement.")
        return proof

    async def cancel_pairing(self, *, attempt: str, generation: str) -> None:
        """Cancel the attempt only on the worker that began it."""
        result = await self.request(
            CancelPairingRequest(attempt=attempt, expected_generation=generation)
        )
        if (
            set(result) != {"deployment_digest", "generation", "cancelled"}
            or result["generation"] != generation
            or result["cancelled"] is not True
        ):
            raise LocalControlError("Invalid pairing acknowledgement.")

    async def take_review_connection(
        self, *, attempt: str, generation: str
    ) -> VerifiedConnection | None:
        """Trusted launcher only. No identity is supplied by the browser."""
        result = await self.request(
            ReviewReceiptRequest(attempt=attempt, expected_generation=generation)
        )
        if result.get("generation") != generation or "connection" not in result:
            raise LocalControlError("Invalid review receipt.")
        if result["connection"] is None:
            return None
        try:
            connection = VerifiedConnection.model_validate(
                result["connection"], strict=True
            )
        except ValidationError:
            raise LocalControlError("Invalid review receipt.") from None
        if (
            connection.issuer != self._deployment.identity_issuer
            or connection.subject != self._deployment.owner_subject
            or connection.resource != self._deployment.resource_url
        ):
            raise LocalControlError("Invalid review receipt.")
        return connection

    async def lock(self) -> dict[str, JsonValue]:
        """Deny the lease and drain admitted publication."""
        return await self.request(LockRequest())

    async def resume(
        self, *, expected_generation: str | None = None
    ) -> dict[str, JsonValue]:
        """Require an explicit acknowledgement from the monitored worker."""
        result = await self.request(
            ResumeRequest(expected_generation=expected_generation)
        )
        if (
            result.get("session_bound") is not True
            or result.get("locked") is not False
            or result.get("available") is not True
            or "expires_at" not in result
            or result["expires_at"] is not None
            or (
                expected_generation is not None
                and result.get("generation") != expected_generation
            )
        ):
            raise LocalControlError("Local resume acknowledgement is unavailable.")
        return result

    async def unlock(
        self, duration_seconds: float, *, expected_generation: str | None = None
    ) -> dict[str, JsonValue]:
        """Ask the worker to verify a key and issue a finite lease."""
        result = await self.request(
            UnlockRequest(
                duration_seconds=duration_seconds,
                expected_generation=expected_generation,
            )
        )
        if (
            expected_generation is not None
            and result.get("generation") != expected_generation
        ):
            raise LocalControlError("Local unlock acknowledgement is unavailable.")
        return result

    async def revoke(self, grant_id: str | None = None) -> dict[str, JsonValue]:
        """Withdraw one grant or all grants."""
        return await self.request(RevokeRequest(grant_id=grant_id))

    async def approve(
        self,
        approval: GrantApproval,
        *,
        expected_generation: str | None = None,
        require_unapproved: bool = False,
    ) -> dict[str, JsonValue]:
        """Submit explicit disclosure terms without creating a lease."""
        return await self.request(
            ApproveRequest(
                approval=approval,
                expected_generation=expected_generation,
                require_unapproved=require_unapproved,
            )
        )

    async def stop(self) -> dict[str, JsonValue]:
        """Request stop; exclusive ownership must separately prove quiescence."""
        return await self.request(StopRequest())


async def _helper() -> None:
    data = sys.stdin.buffer.read(CONTROL_MAX_BYTES + 1)
    _validate_json(data)
    request = _REQUEST_ADAPTER.validate_json(data, strict=True)
    _validate_endpoint(Path.cwd())
    reply = await request_control(Path(_CONTROL_NAME), request)
    sys.stdout.buffer.write(_encode(reply))
    sys.stdout.buffer.flush()


if __name__ == "__main__":
    if len(sys.argv) != 1:
        raise SystemExit(2)
    try:
        asyncio.run(_helper())
    except Exception:
        raise SystemExit(1) from None
