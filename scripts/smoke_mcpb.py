"""Install a built .mcpb the way Claude Desktop does and use it for real.

Unpacks the bundle outside the checkout, runs the command its manifest declares
with an empty uv cache and home, and answers no setup prompt, because Claude
Desktop shows none. Then removes and reinstalls the extension to prove the ledger
outlives it.
"""

import argparse
import asyncio
import json
import os
import shutil
import subprocess  # noqa: S404  # runs the bundle's own declared command
import sys
import tempfile
import time
import zipfile
from pathlib import Path
from typing import Any

from mcp import ClientSession, types
from mcp.client.stdio import StdioServerParameters, stdio_client

# A headless machine has no OS keyring. This stands in for one, on disk so the
# key survives the restart between the two launches.
_KEYRING_MODULE = """\
import json, os, pathlib
from keyring.backend import KeyringBackend
from keyring.errors import PasswordDeleteError

STORE = pathlib.Path(os.environ["SMOKE_KEYRING_STORE"])

class SmokeKeyring(KeyringBackend):
    priority = 1
    def _load(self):
        return json.loads(STORE.read_text()) if STORE.exists() else {}
    def get_password(self, service, username):
        return self._load().get(f"{service}/{username}")
    def set_password(self, service, username, password):
        STORE.write_text(json.dumps({**self._load(), f"{service}/{username}": password}))
    def delete_password(self, service, username):
        data = self._load()
        if data.pop(f"{service}/{username}", None) is None:
            raise PasswordDeleteError(username)
        STORE.write_text(json.dumps(data))
"""


def unpack(bundle: Path, extension: Path) -> StdioServerParameters:
    """Unpack the bundle and return the launch command its manifest declares."""
    shutil.rmtree(extension, ignore_errors=True)
    with zipfile.ZipFile(bundle) as archive:
        archive.extractall(extension)
    manifest = json.loads((extension / "manifest.json").read_text())
    launch = manifest["server"]["mcp_config"]
    settings = {
        f"${{user_config.{key}}}": option["default"]
        for key, option in manifest["user_config"].items()
    }
    return StdioServerParameters(
        command=launch["command"],
        args=[arg.replace("${__dirname}", str(extension)) for arg in launch["args"]],
        env={name: settings.get(value, value) for name, value in launch["env"].items()},
    )


def clean_env(work: Path) -> dict[str, str]:
    """Return an environment holding nothing of the checkout or this machine."""
    modules = work / "keyring"
    modules.mkdir()
    (modules / "smoke_keyring.py").write_text(_KEYRING_MODULE)
    home = work / "home"
    home.mkdir()
    inherited = {
        name: value
        for name, value in os.environ.items()
        # Proxy and certificate settings are the network, not the machine.
        if name == "PATH" or name.upper().endswith(("_PROXY", "_CERT_FILE", "_TLS"))
    }
    return {
        **inherited,
        "HOME": str(home),
        "UV_CACHE_DIR": str(work / "uv-cache"),
        "UV_PYTHON_INSTALL_DIR": str(work / "uv-python"),
        "PYTHONPATH": str(modules),
        "PYTHON_KEYRING_BACKEND": "smoke_keyring.SmokeKeyring",
        "SMOKE_KEYRING_STORE": str(work / "keyring.json"),
    }


def _data(result: types.CallToolResult) -> Any:
    content = result.content[0]
    if result.is_error or not isinstance(content, types.TextContent):
        raise RuntimeError(f"Tool call failed: {result.content}")
    payload = json.loads(content.text)
    if payload.get("error"):
        raise RuntimeError(f"Tool returned an error: {payload['error']}")
    return payload["data"]


async def launch_and_read(server: StdioServerParameters) -> float:
    """Start the server, make two reads, and return seconds until it was ready."""
    started = time.monotonic()
    async with stdio_client(server) as (read, write):
        # No elicitation callback: setup must finish without a prompt.
        async with ClientSession(read, write) as session:
            await session.initialize()
            ready = time.monotonic() - started
            if not (await session.list_tools()).tools:
                raise RuntimeError("The server listed no tools.")
            _data(await session.call_tool("system_status", {}))
            _data(await session.call_tool("sql_schema", {}))
    return ready


def check_installed_from_bundle(extension: Path, env: dict[str, str]) -> None:
    """Fail unless MoneyBin and its programs came intact from the bundled wheel."""
    python = extension / ".venv" / "bin" / "python"
    location = subprocess.run(  # noqa: S603  # the bundle's own interpreter
        [str(python), "-c", "import moneybin; print(moneybin.__file__)"],
        cwd=extension,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    if not Path(location).resolve().is_relative_to(extension.resolve()):
        raise RuntimeError(f"MoneyBin was imported from {location}.")
    checker = Path(__file__).with_name("check_remote_bundle.py")
    subprocess.run([str(python), "-I", str(checker)], cwd=extension, check=True)  # noqa: S603  # the bundle's own interpreter


def check_offline_failure(bundle: Path, work: Path, env: dict[str, str]) -> None:
    """A first launch with no network must exit with a reason, not hang."""
    server = unpack(bundle, work / "offline-extension")
    result = subprocess.run(  # noqa: S603  # the manifest's declared command
        [server.command, *server.args],
        cwd=work,
        env={
            **env,
            **(server.env or {}),
            "UV_OFFLINE": "1",
            "UV_CACHE_DIR": str(work / "empty-cache"),
        },
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    if result.returncode == 0 or not result.stderr.strip() or result.stdout:
        raise RuntimeError("An offline first launch did not fail clearly.")


def main() -> int:
    """Run the smoke test from the command line."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    bundle = parser.parse_args().bundle.resolve()

    # resolve(): macOS temp paths run through a symlink.
    work = Path(tempfile.mkdtemp(prefix="moneybin-mcpb-")).resolve()
    extension = work / "extension"
    env = clean_env(work)

    def install() -> StdioServerParameters:
        server = unpack(bundle, extension)
        return server.model_copy(
            update={"env": {**env, **(server.env or {})}, "cwd": str(work)}
        )

    cold = asyncio.run(launch_and_read(install()))
    print(f"==> First launch, empty cache: ready in {cold:.1f}s")  # noqa: T201  # script output
    check_installed_from_bundle(extension, env)

    shutil.rmtree(extension)
    profiles = work / "home" / ".moneybin" / "profiles"
    if len(ledgers := list(profiles.glob("*/moneybin.duckdb"))) != 1:
        raise RuntimeError(f"Expected one ledger outliving the extension: {ledgers}")

    warm = asyncio.run(launch_and_read(install()))
    if list(profiles.glob("*/moneybin.duckdb")) != ledgers:
        raise RuntimeError("Reinstalling did not reopen the same ledger.")
    print(f"==> Reinstalled over the same ledger: ready in {warm:.1f}s")  # noqa: T201  # script output

    check_offline_failure(bundle, work, env)
    print("==> Offline first launch failed with a reason")  # noqa: T201  # script output
    shutil.rmtree(work)
    print(f"✅ {bundle.name} passed the install smoke test")  # noqa: T201  # script output
    return 0


if __name__ == "__main__":
    sys.exit(main())
