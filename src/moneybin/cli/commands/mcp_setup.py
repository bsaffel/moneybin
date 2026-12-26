"""Launch the private, operator-only assistant setup page."""

import asyncio
import re
import subprocess  # noqa: S404  # fixed macOS system opener
import sys
from typing import Annotated

import typer

from moneybin.cli.render import render_note
from moneybin.cli.utils import get_verbose_flag, resolve_profile, stash_cli_flags
from moneybin.config import get_current_profile, register_profile_resolver
from moneybin.errors import UserError
from moneybin.utils.user_config import normalize_profile_name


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
) -> None:
    """Review desktop setup or a redacted report export on this Mac.

    Opens one temporary local page. No installation, export or live access.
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

    render_note(f"Opening local setup for profile {selected}. Press Ctrl+C to stop.")
    routes = setup_routes(profile=selected, launch_context="cli")
    outcome = asyncio.run(launch_setup(routes, open_browser=open_browser))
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
    render_note(f"Setup review {outcome}. Nothing installed, exported or shared.")
