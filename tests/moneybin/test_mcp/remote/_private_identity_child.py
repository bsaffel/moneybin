"""Synthetic owned provider executable; never loads real profiles or credentials."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from pathlib import Path
from typing import Any

from tests.moneybin.test_mcp.remote.test_identity_setup import SetupBackend
from tests.moneybin.test_mcp.remote.test_pocket import CLIENT, VALUE

DIAGNOSTICS = Path.cwd().parent / "diagnostics"


class PersistentBackend(SetupBackend):
    """Reuse the protocol fixture while persisting synthetic provider progress."""

    async def handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        if not Path("malformed-health").exists():
            await super().handle(reader, writer)
            return
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            with (DIAGNOSTICS / "malformed-requests").open("a") as stream:
                stream.write(head.decode("ascii").split("\r\n", 1)[0] + "\n")
            writer.write(b"INVALID HTTP RESPONSE\r\n\r\n")
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()

    def respond(self, method: str, path: str, body: Any) -> tuple[int, Any]:
        with (DIAGNOSTICS / "requests.jsonl").open("a") as stream:
            stream.write(json.dumps([method, path]) + "\n")
        if path == "/healthz":
            if (
                "x-api-key" in self.requests[-1][2]
                or "authorization" in self.requests[-1][2]
            ):
                return 500, None
            if Path("health-redirect").exists():
                return 302, None
            if Path("health-not-ready").exists():
                return 503, None
            if Path("delay-provider").exists():
                self.delay = 30
            if Path("die-during-provision").exists():
                self.delay = 30
                asyncio.get_running_loop().call_later(0.15, os._exit, 0)
            return 204, None
        if Path("fail-provider").exists():
            return 500, {}
        if (
            path.endswith("/webauthn-credentials")
            and (DIAGNOSTICS / "no-passkey").exists()
        ):
            return 200, []
        result = super().respond(method, path, body)
        Path("identity-data/provider.json").write_text(
            json.dumps({
                "users": self.users,
                "clients": self.clients,
                "secrets": self.secrets,
            })
        )
        if path == f"/api/admin/clients/{CLIENT}/secrets":
            if Path("die-after-provision").exists():
                os._exit(0)
        return result


async def main() -> None:
    """Serve only the private synthetic socket under the owned child cwd."""
    if Path("ignore-term").exists():
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    (DIAGNOSTICS / "started.json").write_text(
        json.dumps({
            "pid": os.getpid(),
            "argv": sys.orig_argv[1:],
            "environment_keys": sorted(os.environ),
            "journal_exists": Path("identity-data/setup-journal.json").is_file(),
        })
    )
    sys.stdout.write(os.environ.get("STATIC_API_KEY", "") + "\n" + VALUE + "\n")
    sys.stdout.flush()
    sys.stderr.write(os.environ.get("ENCRYPTION_KEY", "") + "\n")
    sys.stderr.flush()
    if Path("die-before-socket").exists():
        return
    if Path("no-socket").exists():
        await asyncio.Event().wait()
    if Path("unsafe-socket").exists():
        Path("pocket.sock").write_text("unknown synthetic endpoint")
        await asyncio.Event().wait()
    # The backend never consults either reference; lifecycle tests own real locks.
    backend = PersistentBackend(bootstrap=None, ownership=None)  # type: ignore[arg-type]
    saved = Path("identity-data/provider.json")
    if saved.exists():
        data = json.loads(saved.read_text())
        backend.users = data["users"]
        backend.clients = data["clients"]
        backend.secrets = data["secrets"]
    if Path("die-during-health").exists():
        backend.delay = 30

        async def die_later() -> None:
            await asyncio.sleep(0.15)
            os._exit(0)

        asyncio.create_task(die_later())
    # The parent checks permissions as soon as the socket name is visible.
    previous = os.umask(0o177)
    try:
        server = await asyncio.start_unix_server(backend.handle, "pocket.sock")
    finally:
        os.umask(previous)
    if Path("exit-after-bind").exists():
        os._exit(0)
    if Path("health-eventually-ready").exists():

        async def ready_later() -> None:
            await asyncio.sleep(0.15)
            Path("health-not-ready").unlink()

        asyncio.create_task(ready_later())
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
