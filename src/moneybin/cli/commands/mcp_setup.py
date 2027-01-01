"""Launch the private, operator-only assistant setup page."""

import asyncio
import re
import subprocess  # noqa: S404  # fixed macOS system opener
import sys
from typing import TYPE_CHECKING, Annotated

import typer

from moneybin.cli.render import render_note
from moneybin.cli.utils import get_verbose_flag, resolve_profile, stash_cli_flags
from moneybin.config import get_current_profile, register_profile_resolver
from moneybin.errors import UserError
from moneybin.utils.user_config import normalize_profile_name

if TYPE_CHECKING:
    from moneybin.services.assistant_setup.connection import GuidedSetup


def live_setup(profile: str) -> "GuidedSetup":
    """Connect only to the selected profile's already enabled deployment."""
    from moneybin.mcp.remote.guided_setup import GuidedSetupAdapter
    from moneybin.mcp.remote.native_session import native_request
    from moneybin.services.assistant_setup.connection import (
        ConnectionPhase,
        Readiness,
        StalePreflightError,
    )
    from moneybin.services.profile_service import ProfileService
    from moneybin.services.remote_access.control_client import RemoteOperatorClient
    from moneybin.services.remote_access.models import ProfileDeployment

    class ConfiguredReadiness(Readiness):
        def phase(self) -> ConnectionPhase:
            # Reconnection has no enrollment steps. The adapter checks worker
            # readiness and pairing verifies sign-in, not a saved passkey flag.
            return "waiting_for_runtime"

    async def configured(deployment: ProfileDeployment) -> Readiness:
        if not ProfileService().is_registered(deployment.profile_id):
            raise StalePreflightError
        return ConfiguredReadiness(
            address=deployment.resource_url,
            profile="pass",
            helpers="unknown",
            storage="unknown",
            owner="unknown",
            communication="unknown",
            identity=True,
            passkey=False,
            published=True,
        )

    return GuidedSetupAdapter(
        native_request(profile).spec.deployment,
        readiness=configured,
        activity=RemoteOperatorClient.client_activity,
        financial_changes=True,
    )


def open_browser(url: str) -> bool:
    """Pass only a generated loopback URL to Launch Services, via stdin."""
    if sys.platform != "darwin" or not re.fullmatch(
        r"http://127\.0\.0\.1:[0-9]+/#[A-Za-z0-9_-]+", url
    ):
        return False
    # A browser command from BROWSER could echo the fragment. Keep it out
    # of the process list and suppress system diagnostics that might repeat it.
    return (
        subprocess.run(  # fixed binary, restricted URL alphabet
            ["/usr/bin/osascript", "-"],
            input=f'open location "{url}"\n',
            text=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
            check=False,
        ).returncode
        == 0
    )


def remote_setup(
    ctx: typer.Context,
    profile: Annotated[
        str | None, typer.Option("--profile", "-p", help="Existing MoneyBin profile.")
    ] = None,
    live: Annotated[
        bool,
        typer.Option(
            "--live", help="Offer live pairing for an already enabled remote profile."
        ),
    ] = False,
) -> None:
    """Review assistant setup on this Mac.

    The temporary page offers desktop and export guidance by default.
    --live adds a connection review. It cannot start or publish the service.
    """
    from moneybin.services.profile_service import ProfileService
    from moneybin.setup_http import launch_setup
    from moneybin.setup_http.app import setup_routes

    root = ctx.find_root().params.get("profile_name")
    try:
        names: set[str] = set()
        for name in (root, profile):
            if name is not None:
                if "/" in name or "\\" in name:
                    raise ValueError("Select a profile by name.")
                names.add(normalize_profile_name(name))
        if len(names) > 1:
            raise ValueError("Conflicting --profile options. Select one profile.")
    except ValueError as exc:
        raise typer.BadParameter(str(exc), param_hint="--profile") from exc

    register_profile_resolver(None)
    if names:
        stash_cli_flags(names.pop(), get_verbose_flag())
    try:
        resolve_profile(read_only=True, profile_logging=False)
        selected = get_current_profile(auto_resolve=False)
        if not ProfileService().is_registered(selected):
            selected = None
    except UserError:
        selected = None
    except (OSError, ValueError, RuntimeError) as exc:
        render_note(
            "Cannot read the profile. Check your local settings and retry.", warn=True
        )
        raise typer.Exit(1) from exc
    if not selected:
        render_note(
            "Choose a registered profile with --profile NAME. "
            "For first-run setup, run moneybin profile create NAME.",
            warn=True,
        )
        raise typer.Exit(1)

    try:
        guided = live_setup(selected) if live else None
    except (RuntimeError, ValueError, OSError, ImportError):
        render_note(
            "Live setup requires an already enabled remote profile and the Mac runtime. "
            "Retry without --live for desktop or export guidance.",
            warn=True,
        )
        raise typer.Exit(1) from None

    render_note(f"Opening local setup for profile {selected}. Press Ctrl+C to stop.")
    routes = setup_routes(
        profile=selected, launch_context="cli", guided_setup=guided, configured=live
    )
    outcome = asyncio.run(launch_setup(routes, open_browser=open_browser))
    if live:
        render_note(
            f"Setup {outcome}. Closing setup keeps approvals and any active unlock. "
            "Use the same --home option, if supplied, to check access.\n"
            f"moneybin --profile {selected} mcp remote status",
            warn=outcome in ("blocked", "expired"),
        )
    if outcome in ("blocked", "expired"):
        render_note(
            f"Browser setup {outcome}. Rerun setup or review in this terminal.\n"
            "If you used --home PATH, put the same option immediately after "
            "moneybin in the commands below.\n"
            f"moneybin --profile {selected} mcp install --print --client claude-desktop\n"
            f"moneybin --profile {selected} mcp install --print --client chatgpt-desktop\n"
            f"moneybin --profile {selected} export report --help",
            warn=True,
        )
        raise typer.Exit(1)
    if not live:
        render_note(f"Setup review {outcome}. Nothing installed, exported or shared.")
