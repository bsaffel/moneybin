"""Profile management commands for MoneyBin CLI."""

import logging
from collections.abc import Mapping
from typing import Annotated, cast

import typer

from moneybin import error_codes
from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
    render_or_json,
)
from moneybin.cli.render import build_summary, compose_human_result
from moneybin.cli.utils import (
    abort_cli_error,
    get_terminal_policy,
    handle_cli_errors,
    prompt_home_currency,
)
from moneybin.config import get_current_profile, set_current_profile
from moneybin.database import get_database
from moneybin.errors import UserError, classify_user_error
from moneybin.privacy.payloads.profile import (
    ProfileConfigSetPayload,
    ProfileCreatePayload,
    ProfileDeletePayload,
    ProfileSetPayload,
    ProfileSwitchPayload,
)
from moneybin.protocol.envelope import build_envelope
from moneybin.services.mutation_context import current_operation_id
from moneybin.services.profile_service import (
    ProfileExistsError,
    ProfileService,
)
from moneybin.services.profile_settings_service import (
    MANAGED_SETTING_KEYS,
    ProfileSettingsService,
)

logger = logging.getLogger(__name__)

app = typer.Typer(
    help="Manage user profiles (create, list, switch, delete, show, set)",
    no_args_is_help=True,
)


def _emit_receipt(
    title: str, pairs: list[tuple[str, str]], *, disclosures: list[str] | None = None
) -> None:
    """Print one unpaged mutation receipt to stdout."""
    policy = get_terminal_policy()
    emit_human_result(
        compose_human_result(
            [build_summary(pairs, title=title, terminal=policy)],
            disclosures=disclosures or (),
        ),
        policy=policy,
        finite_read=False,
        receipt=True,
    )


def _emit_read(title: str, pairs: list[tuple[str, str]], *, no_pager: bool) -> None:
    """Print one pageable profile answer, including an empty answer's scope."""
    policy = get_terminal_policy(no_pager=no_pager)
    emit_human_result(
        compose_human_result([build_summary(pairs, title=title, terminal=policy)]),
        policy=policy,
        finite_read=True,
        no_pager=no_pager,
    )


def _normalize_mutation_profile(name: str, output: OutputFormat) -> str:
    """Return the canonical target or end the command before any side effect."""
    from moneybin.utils.user_config import normalize_profile_name

    try:
        return normalize_profile_name(name)
    except ValueError as error:
        abort_cli_error(error, output=output, exit_code=1)


def _saved_active_profile(svc: ProfileService) -> str | None:
    """The saved default profile, whatever this process was told to use."""
    return next((str(p["name"]) for p in svc.list() if p["active"]), None)


@app.command("create")
def profile_create(
    name: Annotated[str, typer.Argument(help="Profile name (will be normalized)")],
    reporting_timezone: Annotated[
        str | None,
        typer.Option(
            "--reporting-timezone",
            help="IANA reporting timezone; fresh headless profiles use UTC.",
        ),
    ] = None,
    home_currency: Annotated[
        str | None,
        typer.Option(
            "--home-currency",
            help=(
                "ISO 4217 home currency, such as USD. New accounts use it when "
                "their file states none. If unset, prompts when interactive and "
                "stays unset when not."
            ),
        ),
    ] = None,
    init_inbox: Annotated[
        bool | None,
        typer.Option(
            "--init-inbox/--no-init-inbox",
            help=(
                "Create the import-inbox layout (<inbox_root>/<profile>/"
                "{inbox,processed,failed,pending}/; inbox_root defaults to "
                "~/Documents/MoneyBin). If unset, prompts when interactive "
                "and skips when not."
            ),
        ),
    ] = None,
    output: OutputFormat = output_option,
) -> None:
    """Create a profile, or finish setting up a half-made one, and make it active.

    Creates the directory structure, config, and encrypted database. A directory
    left unregistered by a bare `db init`, a hand `mkdir`, or an interrupted delete
    is completed in place rather than refused — an existing database is preserved
    untouched. Refuses only when a fully registered profile already exists.

    The profile becomes the active default, so the next command runs against it.
    When another profile was active, the receipt names it and how to switch back.
    """
    normalized = _normalize_mutation_profile(name, output)
    svc = ProfileService()
    if init_inbox is None:
        init_inbox = (
            typer.confirm(
                f"Set up the import inbox at {svc.inbox_root(normalized)}/?",
                default=True,
            )
            if get_terminal_policy().interactive
            else False
        )
    # A directory with no config.yaml is completed in place rather than refused, and
    # it may already hold a `db init`'d database. Ask both questions before the call:
    # "Created" would hide the adoption from the person whose data is in there, and
    # claiming we preserved a database that never existed is just as wrong.
    adopting = svc.exists(name)
    preserving_db = adopting and svc.has_database(name)
    if reporting_timezone is None and not preserving_db:
        if get_terminal_policy().interactive:
            from moneybin.services.profile_settings_service import (
                suggest_reporting_timezone,
            )

            reporting_timezone = typer.prompt(
                "Reporting timezone (IANA)", default=suggest_reporting_timezone()
            )
        else:
            reporting_timezone = "UTC"
    if home_currency is None and not preserving_db:
        home_currency = prompt_home_currency()
    previous = _saved_active_profile(svc)
    try:
        profile_dir = svc.create(
            name,
            init_inbox=init_inbox,
            reporting_timezone=reporting_timezone,
            home_currency=home_currency,
        )
    except ProfileExistsError as e:
        abort_cli_error(
            UserError(str(e), code=error_codes.MUTATION_INVALID_INPUT),
            output=output,
            exit_code=1,
        )
    except Exception as e:
        known = classify_user_error(e)
        abort_cli_error(
            UserError(
                f"Failed to create profile '{name}': {known.message if known else e}",
                code=known.code if known else error_codes.INFRA_UNCLASSIFIED_ERROR,
                hint=f"Run 'moneybin profile create {name}' to retry",
            ),
            output=output,
            exit_code=1,
        )
    # Every walkthrough's next command expects the profile it just created; an
    # unactivated one sent it to the previous profile or the first-run wizard.
    # The profile is committed by now, so a failed activation must not read as a
    # failed create: retrying `create` would only report that it exists.
    activation_error: UserError | None = None
    try:
        svc.switch(normalized)
    except OSError as e:
        unchanged = previous or "none"
        failure = UserError(
            f"Profile '{normalized}' was created but could not be made active "
            f"(active profile is still {unchanged}): {e}",
            code=error_codes.INFRA_IO_ERROR,
            hint=f"Activate it with: moneybin profile switch {normalized}",
        )
        if output == OutputFormat.JSON:
            abort_cli_error(failure, output=output, exit_code=1)
        activation_error = failure
    marker = "" if activation_error else " (active)"
    pairs = [("Profile", f"{normalized}{marker}"), ("Location", str(profile_dir))]
    timezone = svc.reporting_timezone(normalized)
    pairs.append(("Reporting timezone", timezone))
    currency = svc.home_currency(normalized)
    pairs.append(("Home currency", currency or "not set"))
    if preserving_db:
        pairs.append(("Database", "Existing database was preserved."))
    steps: list[str] = []
    if currency is None:
        steps.append(
            "Set your home currency: moneybin profile set home_currency <CODE>"
        )
    if activation_error is None and previous is not None and previous != normalized:
        steps.append(f"Switch back to {previous}: moneybin profile switch {previous}")
    inbox_root = str(svc.inbox_root(normalized)) if init_inbox else None
    render_or_json(
        build_envelope(
            data=ProfileCreatePayload(
                name=normalized,
                path=str(profile_dir),
                previous_profile=previous,
                reporting_timezone=timezone,
                home_currency=currency,
                completed_existing=adopting,
                database_preserved=preserving_db,
                inbox_path=inbox_root,
            ),
            actions=steps,
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    _emit_receipt(
        "Profile setup completed" if adopting else "Profile created",
        pairs,
        disclosures=[f"{get_terminal_policy().symbols.action} {s}" for s in steps],
    )
    if inbox_root is not None:
        from moneybin.services.inbox_service import INBOX_LAYOUT

        _emit_receipt(
            "Import inbox ready",
            [
                ("Location", inbox_root),
                ("Folders", ", ".join(f"{d}/" for d in INBOX_LAYOUT)),
            ],
        )
    if activation_error is not None:
        abort_cli_error(activation_error, output=output, exit_code=1)


@app.command("list")
def profile_list(
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    no_pager: bool = no_pager_option,
) -> None:
    """List all profiles, marking the active one."""
    svc = ProfileService()
    profiles = svc.list()

    render_or_json(
        build_envelope(data=profiles, sensitivity="low"),
        output,
        cli_actor="profile_list",
    )
    if output == OutputFormat.JSON:
        return

    if not profiles:
        _emit_read(
            "Profiles",
            [
                ("Result", "No profiles found."),
                ("Next", "moneybin profile create <name>"),
            ],
            no_pager=no_pager,
        )
        return
    _emit_read(
        "Profiles",
        [
            ("Profile", f"{p['name']}{' (active)' if p['active'] else ''}")
            for p in profiles
        ],
        no_pager=no_pager,
    )


@app.command("switch")
def profile_switch(
    name: Annotated[str, typer.Argument(help="Profile name to switch to")],
    output: OutputFormat = output_option,
) -> None:
    """Set a different profile as the active default."""
    normalized = _normalize_mutation_profile(name, output)
    svc = ProfileService()
    with handle_cli_errors(payload_type=ProfileSwitchPayload):
        previous = _saved_active_profile(svc)
        svc.switch(normalized)
    render_or_json(
        build_envelope(
            data=ProfileSwitchPayload(name=normalized, previous_profile=previous)
        ),
        output,
    )
    if output == OutputFormat.JSON:
        return
    _emit_receipt("Profile switched", [("Active profile", normalized)])


@app.command("delete")
def profile_delete(
    name: Annotated[str, typer.Argument(help="Profile name to delete")],
    yes: Annotated[
        bool,
        typer.Option("--yes", "-y", help="Skip confirmation prompt"),
    ] = False,
    output: OutputFormat = output_option,
) -> None:
    """Delete a profile and all its data (database, logs, config)."""
    normalized = _normalize_mutation_profile(name, output)
    svc = ProfileService()
    typer.echo(
        "Remote grants remain after local profile deletion. Deleting this profile "
        "removes its local sync identity and credentials. Disconnect linked Plaid "
        "and SimpleFIN connections before deleting:\n"
        f"  Inspect: moneybin --profile {normalized} sync status --output json\n"
        "Use each returned connection's id as <connection-id>:\n"
        f"  Disconnect each: moneybin --profile {normalized} sync disconnect "
        "--connection-id <connection-id>\n"
        "Follow any remaining revocation instructions from disconnect; "
        "SimpleFIN Bridge may require manual revocation.",
        err=True,
    )
    if not yes:
        unconfirmed = UserError(
            "Deleting a profile needs explicit confirmation. "
            "Re-run with --yes to confirm.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
        )
        policy = get_terminal_policy()
        if not policy.interactive:
            abort_cli_error(unconfirmed, output=output, exit_code=1)
        try:
            confirm = typer.confirm(
                f"Delete profile '{normalized}' and ALL its data? This cannot be undone.",
                default=False,
                err=True,
            )
        except typer.Abort:
            abort_cli_error(unconfirmed, output=output, exit_code=1)
        if not confirm:
            _emit_receipt(
                "Deletion cancelled",
                [("Result", f"Profile {normalized} was not deleted.")],
            )
            return
    with handle_cli_errors(payload_type=ProfileDeletePayload):
        svc.delete(normalized)
    render_or_json(
        build_envelope(data=ProfileDeletePayload(name=normalized, status="deleted")),
        output,
    )
    if output == OutputFormat.JSON:
        return
    _emit_receipt("Profile deleted", [("Profile", normalized)])


def _active_profile_name(svc: ProfileService) -> str | None:
    """The profile this process would act on, or None when there is none.

    `main_callback` deliberately skips lazy profile resolution for the `profile`
    group — `profile create` must run before any profile exists — so module
    state is unset unless `--profile`/`MONEYBIN_PROFILE` was explicit. Falling
    back to the persisted default is what keeps this answer the same one
    `ProfileService` gives; comparing the two as if they were one source of
    truth is how `profile show` silently dropped its settings section.
    """
    try:
        return get_current_profile(auto_resolve=False)
    except RuntimeError:
        return _saved_active_profile(svc)


def _read_managed_settings(
    svc: ProfileService, info: Mapping[str, object]
) -> dict[str, object]:
    """Managed settings for a profile, or ``{}`` when its database is unreachable.

    Only the active profile's database is open to this process, and only once
    it exists — `profile show other-profile` legitimately has nothing to read.
    """
    name = str(info["name"])
    if not info["database_exists"] or name != _active_profile_name(svc):
        return {}
    set_current_profile(name)
    with get_database(read_only=True) as db:
        settings = ProfileSettingsService(db).get_settings()
    return {
        "reporting_timezone": settings.reporting_timezone,
        "home_currency": settings.home_currency,
        "display_currency_targets": settings.display_currency_targets,
    }


def _set_managed_setting(
    svc: ProfileService,
    target: str,
    key: str,
    value: str,
    *,
    explicit_profile: str | None,
) -> None:
    """Write one managed setting to the target profile's database.

    Unlike ``config.yaml``, which is a plain file this process can write for any
    profile, a managed setting lives in the target's encrypted database. Writing
    the *active* profile's value when the user named another one would be a
    silent wrong-target write, so that case errors instead.
    """
    info = svc.show(target)
    name = str(info["name"])
    if explicit_profile is not None and name != _active_profile_name(svc):
        raise UserError(
            f"{key} is stored in profile {name}'s database, which is not "
            f"the active profile. Switch to it first: "
            f"moneybin profile switch {name}",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    if not info["database_exists"]:
        raise UserError(
            f"{key} is stored in the profile's database, which does not exist "
            f"yet. Create it first: moneybin db init",
            code=error_codes.MUTATION_INVALID_INPUT,
        )
    # get_database() resolves its path through get_settings(), which reads the
    # activated profile — not `target`. The profile group skips lazy resolution,
    # so without this the ordinary `profile set home_currency EUR` opens nothing
    # and raises an unclassified RuntimeError out of get_settings().
    set_current_profile(name)
    with get_database(read_only=False) as db:
        ProfileSettingsService(db).set_setting(key, value, actor="cli")


@app.command("show")
def profile_show(
    name: Annotated[
        str | None,
        typer.Argument(help="Profile name (defaults to active profile)"),
    ] = None,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,  # show has no info chatter; only data lines
    no_pager: bool = no_pager_option,
) -> None:
    """Show resolved settings for a profile."""
    svc = ProfileService()
    if name is None:
        try:
            name = get_current_profile(auto_resolve=False)
        except RuntimeError:
            name = None
    # `show` reads managed settings out of the encrypted database now, so a
    # locked or keyless profile raises DatabaseKeyError here. handle_cli_errors
    # turns that into the keychain guidance — a raw traceback on
    # the command a user reaches for when the database is unhealthy is the worst
    # possible moment for one.
    with handle_cli_errors(cli_actor="profile_show"):
        info = svc.show(name)
        info["settings"] = _read_managed_settings(svc, info)
        render_or_json(
            build_envelope(data=info, sensitivity="low"),
            output,
            cli_actor="profile_show",
        )
        if output == OutputFormat.JSON:
            return
        marker = " (active)" if info["active"] else ""
        db_status = "exists" if info["database_exists"] else "not created"
        details = [
            ("Profile", f"{info['name']}{marker}"),
            ("Path", str(info["path"])),
            ("Database", str(info["database_path"])),
            ("DB state", db_status),
        ]
        policy = get_terminal_policy(no_pager=no_pager)
        parts: list[object] = [build_summary(details, title="Profile", terminal=policy)]
        if info.get("config"):
            config_pairs: list[tuple[str, str]] = []
            config = cast(Mapping[str, object], info["config"])
            for section, values in config.items():
                if isinstance(values, Mapping):
                    section_values = cast(Mapping[str, object], values)
                    for k, v in section_values.items():
                        config_pairs.append((f"{section}.{k}", str(v)))
            if config_pairs:
                parts.append(
                    build_summary(
                        config_pairs, title="Config (config.yaml)", terminal=policy
                    )
                )
        settings: dict[str, object] = info["settings"]  # type: ignore[assignment]  # always set above
        if settings:
            setting_pairs: list[tuple[str, str]] = []
            for k, v in settings.items():
                if k == "display_currency_targets" and isinstance(v, tuple):
                    targets = cast(tuple[str, ...], v)
                    shown = ", ".join(targets) if targets else "(not set)"
                else:
                    shown = "(not set)" if v is None else v
                setting_pairs.append((k, str(shown)))
            parts.append(
                build_summary(
                    setting_pairs, title="Settings (database)", terminal=policy
                )
            )
        emit_human_result(
            compose_human_result(parts),
            policy=policy,
            finite_read=True,
            no_pager=no_pager,
        )


@app.command("set")
def profile_set(
    key: Annotated[
        str,
        typer.Argument(
            help=(
                "Config key (e.g., logging.level) or managed key "
                "(home_currency, display_currency_targets, reporting_timezone)"
            )
        ),
    ],
    value: Annotated[str, typer.Argument(help="Value to set")],
    name: Annotated[
        str | None,
        typer.Option("--profile", "-p", help="Profile name (defaults to active)"),
    ] = None,
    output: OutputFormat = output_option,
) -> None:
    """Set a configuration value on a profile.

    Dotted ``section.field`` keys write the profile's ``config.yaml``. Undotted
    managed keys (``home_currency``, ``display_currency_targets``) write ``app.profile_settings`` in the
    profile's database, where the report guards can read them.
    """
    svc = ProfileService()
    target: str
    if name:
        target = name
    else:
        try:
            target = get_current_profile(auto_resolve=False)
        except RuntimeError:
            target = _saved_active_profile(svc) or "default"
    target = _normalize_mutation_profile(target, output)
    # A managed key writes the encrypted database, so this path can now raise
    # DatabaseKeyError / DatabaseLockError alongside the config-file errors.
    with handle_cli_errors(payload_type=ProfileSetPayload):
        if key in MANAGED_SETTING_KEYS:
            _set_managed_setting(svc, target, key, value, explicit_profile=name)
            operation_id = current_operation_id()
            settings = _read_managed_settings(svc, svc.show(target))
            render_or_json(
                build_envelope(
                    data=ProfileSetPayload(
                        reporting_timezone=cast(str, settings["reporting_timezone"]),
                        home_currency=cast(str | None, settings["home_currency"]),
                        display_currency_targets=cast(
                            tuple[str, ...], settings["display_currency_targets"]
                        ),
                        operation_id=operation_id,
                    ),
                    actions=[f"Undo with: moneybin system audit undo {operation_id}"],
                ),
                output,
            )
            if output == OutputFormat.JSON:
                return
            saved = settings.get(key)
            if key == "display_currency_targets" and isinstance(saved, tuple):
                targets = cast(tuple[str, ...], saved)
                effect = ", ".join(targets) if targets else "(not set)"
            else:
                effect = str(saved) if saved is not None else "(not set)"
            _emit_receipt(
                "Profile setting saved",
                [("Profile", target), (key, effect)],
            )
            return
        svc.set(target, key, value)
        # Arbitrary config values may be credentials.  The service validated and
        # persisted the value; the receipt names its effect without replaying it.
        render_or_json(
            build_envelope(data=ProfileConfigSetPayload(name=target, key=key)), output
        )
        if output == OutputFormat.JSON:
            return
        _emit_receipt("Profile setting saved", [("Profile", target), ("Setting", key)])
