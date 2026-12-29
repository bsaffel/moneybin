"""Shared helpers for CLI commands."""

from __future__ import annotations

import logging
import os
import re
import shlex
import sys
from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Never

import typer

from moneybin import error_codes
from moneybin.cli.output import OutputFormat, derive_cli_actor, emit_json_error
from moneybin.config import set_current_profile
from moneybin.errors import UserError, classify_user_error, exception_origin
from moneybin.observability import setup_observability
from moneybin.services.mutation_context import operation
from moneybin.utils.user_config import ensure_default_profile, get_default_profile

if TYPE_CHECKING:
    from moneybin.cli.terminal import TerminalPolicy
    from moneybin.config import CLISettings
    from moneybin.database import Database
    from moneybin.matching.engine import MatchResult
    from moneybin.services.refresh_outcome import RefreshStepOutcome
    from moneybin.services.withheld_notice import WithheldAccounts

logger = logging.getLogger(__name__)

# DEPRECATED: direct-human-output — migrate this text path through the shared
# terminal policy; docs/specs/cli-human-experience.md#implementation-boundary-and-migration.

# Profile-resolution provenance: retained in logs and shown only with --verbose.
_profile_source_logger = logger.getChild("profile_source")

_TERMINAL_ESCAPE = re.compile(
    r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|.)"
)
_TERMINAL_CONTROL = re.compile(r"[\x00-\x09\x0b-\x1f\x7f-\x9f]")


def terminal_safe_text(value: object) -> str:
    """Return terminal-safe text without control sequences from external errors."""
    return _TERMINAL_CONTROL.sub("", _TERMINAL_ESCAPE.sub("", str(value)))


def terminal_safe_line(value: object) -> str:
    """``terminal_safe_text`` for one line: nothing in it can start a new one."""
    return "".join(c for c in terminal_safe_text(value) if c.isprintable())


def terminal_safe_step(line: str) -> str:
    """One next-step line to echo, or a note in place of what cannot be shown.

    A step holds a command to paste, so it is withheld, never edited.
    """
    if line.isprintable():
        return line
    label = terminal_safe_line(line.partition(": `")[0])
    return f"{label}: (not shown, because it holds terminal control characters)"


def format_cli_failure(message: object, *, policy: TerminalPolicy | None = None) -> str:
    """Prefix a terminal-safe error with the active policy's failure marker."""
    terminal = policy or get_terminal_policy()
    return f"{terminal.symbols.failure} {terminal_safe_text(message)}"


def format_cli_attention(
    message: object, *, policy: TerminalPolicy | None = None
) -> str:
    """Prefix a terminal-safe warning with the active policy's attention marker."""
    terminal = policy or get_terminal_policy()
    return f"{terminal.symbols.attention} {terminal_safe_text(message)}"


def generated_cli_command(*parts: object) -> str:
    """Build a copyable command without resolving profile or application state."""
    argv = ["moneybin"]
    if _flags.profile is not None:
        argv.extend(("--profile", _flags.profile))
    argv.extend(str(part) for part in parts)
    return shlex.join(argv)


def shell_cli_command(*parts: object) -> str:
    """Build a command that runs in the shell that launched this process.

    In a source checkout `moneybin` is on PATH only inside `uv run`, which marks
    the processes it starts with `UV_RUN_RECURSION_DEPTH`.
    """
    launcher = "uv run " if "UV_RUN_RECURSION_DEPTH" in os.environ else ""
    return f"{launcher}{generated_cli_command(*parts)}"


_LEGACY_STATE_MARKER_PREFIX = re.compile(r"^(✅|❌|⚠️?|⏭️?|👀|❓|💡)(?=\s)")


def format_cli_hint(message: object, *, policy: TerminalPolicy | None = None) -> str:
    """Adapt a fixed leading legacy token without rewriting literal hint data."""
    terminal = policy or get_terminal_policy()
    marker_map = {
        "✅": terminal.symbols.success,
        "❌": terminal.symbols.failure,
        "⚠": terminal.symbols.attention,
        "⚠️": terminal.symbols.attention,
        "⏭": terminal.symbols.attention,
        "⏭️": terminal.symbols.attention,
        "👀": terminal.symbols.attention,
        "❓": terminal.symbols.attention,
        "💡": terminal.symbols.action,
    }
    return _LEGACY_STATE_MARKER_PREFIX.sub(
        lambda match: marker_map[match.group(1)], terminal_safe_text(message)
    )


def _error_audit_classification(payload_type: type | None) -> tuple[str, list[str]]:
    """Audit (sensitivity, classes) for a JSON-mode error row.

    Conservative default: without the failed command's payload type we can't
    derive its tier, so default ``"high"`` rather than under-report a
    CRITICAL command's failure as ``"low"`` in ``privacy.log.jsonl`` — the
    failure paths auditors care most about. When ``payload_type`` IS supplied
    (wired by the command), derive the exact tier + classes the success path
    would have logged. A misclassified payload (``PrivacyContractError``) also
    falls back to the conservative ``"high"`` rather than breaking the error
    path.
    """
    if payload_type is None:
        return "high", []
    from moneybin.privacy.classification import classify
    from moneybin.privacy.introspection import PrivacyContractError

    classification = classify(payload_type)
    try:
        return classification.sensitivity, classification.classes_returned
    except PrivacyContractError:
        return "high", []


def emit_json_failure(
    user_error: UserError,
    *,
    cli_actor: str | None = None,
    payload_type: type | None = None,
) -> None:
    """Emit and audit one JSON error through the CLI's shared failure seam."""
    emit_json_error(user_error)
    from moneybin.privacy.log import build_tool_call_event, write_privacy_event

    sensitivity, classes_returned = _error_audit_classification(payload_type)
    actor = cli_actor or derive_cli_actor() or "unknown"
    write_privacy_event(
        build_tool_call_event(
            actor=f"cli.{actor}",
            sensitivity=sensitivity,
            classes_returned=classes_returned,
            row_count=0,
        )
    )


def report_user_error(user_error: UserError) -> None:
    """Print a refusal to the terminal; log only what kind it was.

    A refusal can quote what the caller typed, such as an account number passed
    as an account reference, and nothing filters a log line after it is written.
    So the message and hint go straight to stderr, never through the logger.
    """
    logger.info(f"Command failed: {type(user_error).__name__} ({user_error.code})")
    typer.echo(format_cli_failure(user_error.message), err=True)
    if user_error.hint:
        typer.echo(format_cli_hint(user_error.hint), err=True)


def abort_cli_error(
    error: Exception,
    *,
    output: OutputFormat,
    exit_code: int,
    cli_actor: str | None = None,
    payload_type: type | None = None,
    message: str | None = None,
) -> Never:
    """Emit one classified known failure while preserving the caller's exit code."""
    user_error = classify_user_error(error)
    if user_error is None:
        raise error
    if message is not None:
        user_error.message = message
        user_error.args = (message,)
    with operation():
        if output == OutputFormat.JSON:
            emit_json_failure(
                user_error, cli_actor=cli_actor, payload_type=payload_type
            )
        else:
            report_user_error(user_error)
    raise typer.Exit(exit_code) from error


@contextmanager
def handle_cli_errors(
    *, cli_actor: str | None = None, payload_type: type | None = None
) -> Generator[None, None, None]:
    """Cross-cutting CLI error handler.

    Catches classified user-facing exceptions (DatabaseKeyError,
    DatabaseLockError, DatabaseNotInitializedError, etc.) and exits with
    code 1. When the active output format is JSON (set via ``output_option``
    callback), emits a structured error envelope to stdout; otherwise prints
    the message and any hint to stderr (see ``report_user_error``).
    Unrecognized exceptions propagate unchanged.

    On JSON-mode failure, writes a ``privacy.log.jsonl`` audit row mirroring
    the success-path entry render_or_json writes — keeps failed/blocked CLI
    invocations in the same audit trail. The row's actor is the command the
    user invoked, read off the click context by ``derive_cli_actor`` — so a
    failure and a success from one command name themselves the same way.
    ``cli_actor`` overrides that, and every remaining call site passing it
    does so because its shipped actor string predates the derivation and
    renaming it would falsify the audit trail. ``"unknown"`` survives for the
    one case with nothing to name: a direct call with no click context, from a
    unit test or library code. ``payload_type`` is the command's success-path payload
    type; when supplied the audit row's sensitivity + classes are derived
    from it, otherwise the row defaults to the conservative ``"high"`` tier so
    a CRITICAL command's failure is never under-reported (see
    ``_error_audit_classification``).

    Does NOT open or yield a Database — commands acquire their own
    connections with ``get_database(read_only=...)``.

    Binds one ``operation()`` for the command body so every audit row written
    during this invocation shares one ``operation_id`` (REC-PR1) — the CLI
    half of the surface seam, mirroring the MCP tool decorator.

    """
    with operation():
        try:
            yield
        except typer.Exit:
            # Commands raise typer.Exit for their own early-exit paths
            # (mutually exclusive flags, user-cancelled prompts). Don't run
            # those through the user-error classifier.
            raise
        except Exception as e:
            user_error = classify_user_error(e)
            if user_error is None:
                raise
            if _flags.output == OutputFormat.JSON:
                # JSON-mode errors bypass logger.error intentionally: stdout
                # stays machine-readable for agents and the structured envelope
                # carries the full error context.
                emit_json_failure(
                    user_error, cli_actor=cli_actor, payload_type=payload_type
                )
            else:
                report_user_error(user_error)
            raise typer.Exit(1) from e


def warn_transfers_retired(
    count: int, *, cause: str, rematch_follow_up: bool = False
) -> None:
    """Warn that ``count`` standing transfers the user had accepted were reversed.

    One helper rather than a line per surface because the thing being reported
    is the same everywhere and its recovery route must not drift: every path
    that folds a duplicate can reach the reconciliation, and a user who reads
    the way back on one surface should find it on the next. ``cause`` names what
    collapsed, which is the only part that differs. The reversal itself is
    always this call's doing, so the sentence may claim that much; what it may
    not claim is that this call caused the invalidation. Silent on zero, so the
    warning keeps its meaning.

    ``rematch_follow_up`` is for the accept paths only — see the branch below.
    """
    if not count:
        return
    follow_up = (
        # Only the accept paths. They reconcile inside their own transaction and
        # return, so a transfer the freed legs now allow stays unproposed until
        # some later pass; `TransactionMatcher.run` re-runs Tier 4 itself and
        # would be sending the user back through a pass that just finished.
        "; then run 'moneybin transactions matches run' — the reversal freed "
        "transaction legs a new transfer may now pair"
        if rematch_follow_up
        else ""
    )
    logger.warning(
        format_cli_attention(
            f"Retired {count} previously accepted transfer(s) - {cause}; "
            "inspect with 'moneybin system audit list' and restore with "
            f"'moneybin system audit undo <operation-id>' if that was wrong{follow_up}"
        )
    )


def warn_withheld_accounts(held: WithheldAccounts) -> None:
    """Say what imported data is held back, and the command that restores it.

    Echoed to stderr rather than logged: this is an instruction to the person
    at the terminal, and the command must reach them exactly as written.
    """
    if not held:
        return
    typer.echo(format_cli_attention(held.summary), err=True)
    terminal = get_terminal_policy()
    for repair in held.repairs:
        command = generated_cli_command(*repair.command)
        typer.echo(
            f"   {terminal.symbols.action} "
            f"{terminal_safe_text(f'{repair.rationale} {command}')}",
            err=True,
        )


def warn_refresh_steps(outcome: RefreshStepOutcome | None) -> None:
    """Warn about every best-effort refresh step that failed or came up short.

    One helper for the same reason as :func:`warn_transfers_retired` above, and
    a sharper one: ``refresh(steps=None)`` runs four best-effort steps, so every
    command that closes with a refresh — import, sync pull, inbox drain, sheet
    pull — silently does the same work on the user's behalf. Each of these
    outcomes carries a *different* remedy: re-run the step, wait out an outage,
    record the rate by hand, accept a short span. A surface that prints some of
    them teaches a remedy that does not exist for the ones it drops.

    Silent when every step did what it planned, so a warning keeps its meaning.
    Pairs are named rather than counted: which pair is missing decides whether
    the gap matters at all, and a currency pair discloses no amount.
    """
    if outcome is None:
        return
    warn_withheld_accounts(outcome.withheld)
    investment = outcome.stage("investment_match")
    if investment is not None and (investment.error is not None or not investment.ran):
        from moneybin.adapters.refresh_adapters import refresh_investment_hints

        if investment.error:
            logger.warning(f"⚠️  Investment matching failed: {investment.error}")
        for hint in refresh_investment_hints(outcome):
            logger.warning(f"⚠️  {hint}")
    # Named one at a time rather than looped over `stages`, because the
    # sentences are not interchangeable: each names the remedy for its own step,
    # the rates line has to precede its pair lines below, and the transform
    # stage is deliberately absent — every embedded caller reports the SQLMesh
    # apply through its own `transforms_error`, so warning on it here would
    # print the same failure twice.
    for step, label in (
        ("match", "Matching step failed"),
        ("categorize", "Categorization step failed"),
    ):
        stage = outcome.stage(step)
        if stage is not None and stage.error is not None:
            logger.warning(format_cli_attention(f"{label}: {stage.error}"))
    for domain in outcome.identity_errors:
        logger.warning(
            format_cli_attention(f"{domain.title()} identity backfill failed")
        )
    rates = outcome.stage("rates")
    if rates is not None and rates.error is not None:
        # Ahead of the three pair warnings below, and never instead of them: a
        # crash names no pair, so those lines stay silent and this is the only
        # signal the step failed at all.
        logger.warning(
            format_cli_attention(f"Exchange rate backfill failed: {rates.error}")
        )
    if outcome.rate_pairs_failed:
        logger.warning(
            format_cli_attention(
                f"Exchange rates unavailable for {', '.join(outcome.rate_pairs_failed)}"
            )
        )
    if outcome.rate_pairs_unsupported:
        # Separate line from the one above because the remedy is different, and
        # the remedy is the whole reason to print it: retrying never fills this.
        logger.warning(
            format_cli_attention(
                "No exchange rate series is published for "
                f"{', '.join(outcome.rate_pairs_unsupported)}. "
                "Record these rates yourself with `moneybin fx set`."
            )
        )
    if outcome.rate_pairs_discarded:
        # Hedged, unlike the two above: this pair may have stored most of its
        # span and lost a day at one end, so it says coverage may be short
        # rather than that the pair is missing. Worded around the shortfall
        # rather than around a dropped rate, because the causes that bound the
        # answer's span — a series starting after the window or stopping before
        # it — never sent one to drop.
        logger.warning(
            format_cli_attention(
                "Exchange rate coverage is short for "
                f"{', '.join(outcome.rate_pairs_discarded)}. "
                "Conversion may be incomplete on those dates."
            )
        )


def warn_match_decisions_committed(partial: MatchResult) -> None:
    """Warn that a failed run had already written these decisions.

    Sibling of `warn_transfers_retired`, and one helper for the same reason: a
    tier persists one decision per pair with no transaction around the loop, so
    every command that can reach the tiers can end up here, and the route back to
    the decisions must not drift between them. Retirements are reported
    separately because only they undo something the user decided; these are
    merges and proposals the run made and kept.

    Silent when the run found nothing, so the warning keeps its meaning — a
    failure that committed no decision has none to point at.
    """
    if not partial.has_matches:
        return
    logger.warning(
        format_cli_attention(
            f"Committed {partial.summary().lower()} before matching failed - "
            "those decisions are durable; review them with "
            "'moneybin review list --type matches'"
        )
    )


def abort_mistyped_value(
    flag: str, expected: str, value: str, *, cli_actor: str | None = None
) -> Never:
    """Refuse one argument as a usage error, in the invocation's output format."""
    abort_cli_error(
        ValueError(f"{flag} must be {expected}, got {value!r}"),
        output=_flags.output,
        exit_code=2,
        cli_actor=cli_actor,
    )


def parse_cli_date(value: str, flag: str, *, cli_actor: str | None = None) -> date:
    """Parse an ISO date, exiting 2 on a usage error rather than raising.

    ``flag`` names the argument in the message, so one helper can speak for a
    positional (``PRICE_DATE``) and an option (``--since``) alike. ``cli_actor`` is
    for a command whose audit actor predates ``derive_cli_actor``.
    """
    try:
        return datetime.strptime(
            value, "%Y-%m-%d"
        ).date()  # a calendar date, not an instant
    except ValueError:
        abort_mistyped_value(
            flag, "an ISO date (YYYY-MM-DD)", value, cli_actor=cli_actor
        )


def parse_cli_timestamp(value: str, flag: str) -> datetime:
    """Parse an ISO date or timestamp; one without an offset stays naive."""
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        abort_mistyped_value(
            flag,
            "an ISO date or timestamp (YYYY-MM-DD or YYYY-MM-DDTHH:MM:SS)",
            value,
        )


# The largest amount DECIMAL(18,2) holds. Prices and quantities have wider columns;
# an exchange rate has a narrower one, which its service checks.
_MAX_CLI_DECIMAL = Decimal("9999999999999999.99")


def parse_cli_decimal(
    value: str, flag: str, *, cli_actor: str | None = None
) -> Decimal:
    """Parse a number as an exact, finite Decimal — never through float.

    The finite check is not belt-and-braces: ``Decimal`` parses ``"NaN"`` and
    ``"Infinity"`` as ordinary literals, so without it they survive as numbers
    and fail far downstream — NaN raises ``InvalidOperation`` on the first
    comparison, infinity fails inside DuckDB — reporting an internal error for
    what is a typo.
    """
    try:
        parsed = Decimal(value)
    except InvalidOperation:
        abort_mistyped_value(flag, "a decimal number", value, cli_actor=cli_actor)
    if not parsed.is_finite():
        abort_mistyped_value(flag, "a finite number", value, cli_actor=cli_actor)
    if abs(parsed) > _MAX_CLI_DECIMAL:
        abort_mistyped_value(
            flag,
            "a number with at most 16 digits before the decimal point",
            value,
            cli_actor=cli_actor,
        )
    return parsed


@contextmanager
def sqlmesh_command(
    label: str, *, success: str | None = None
) -> Generator[Database, None, None]:
    """Wrap a SQLMesh-fronted command with progress and factual receipts.

    Opens its own write connection, yields it, and handles both classified
    user errors and SQLMesh's broad untyped exceptions. Binds one
    ``operation()`` for the body so transform commands routed through here
    (not ``handle_cli_errors``) still share one ``operation_id`` per call —
    the same CLI seam REC-PR1 establishes. ``label`` is named to avoid
    shadowing the imported ``operation`` context manager.

    Args:
        label: Verb-noun describing the action (e.g. ``"Seed materialization"``).
            It names the progress stage and final receipt in user vocabulary.
        success: Custom final outcome. Defaults to ``f"{label} completed"``.
    """
    from moneybin.cli.progress import operation_progress
    from moneybin.database import get_database  # defer heavy import
    from moneybin.progress import ProgressEvent

    try:
        with (
            operation(),
            get_database(read_only=False, operation_type="transform_apply") as db,
        ):
            with operation_progress(get_terminal_policy()) as report:
                report(ProgressEvent(label))
                yield db
        from moneybin.cli.output import emit_human_result
        from moneybin.cli.render import build_summary, compose_human_result

        emit_human_result(
            compose_human_result([
                build_summary(
                    [("Outcome", success or f"{label} completed")],
                    title=f"{label} complete",
                )
            ]),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )
    except KeyboardInterrupt:
        from moneybin.cli.output import emit_human_result
        from moneybin.cli.render import build_summary, compose_human_result

        emit_human_result(
            compose_human_result([
                build_summary(
                    [
                        ("Saved state", "Saved scope is unknown"),
                        ("Next step", "`moneybin transform status`"),
                    ],
                    title=f"{label} cancelled",
                )
            ]),
            policy=get_terminal_policy(),
            finite_read=False,
            receipt=True,
        )
        raise typer.Exit(130) from None
    except typer.Exit:
        raise
    except Exception as e:
        user_error = classify_user_error(e)
        if user_error is not None:
            report_user_error(user_error)
        else:
            # The engine message can quote row values, and this line is logged.
            logger.error(
                format_cli_failure(
                    f"{label} failed: {type(e).__name__} "
                    f"at {exception_origin(e.__cause__ or e)}"
                )
            )
        raise typer.Exit(1) from e


@dataclass
class _CLIFlags:
    """Flags stashed by ``main_callback`` for later lazy resolution."""

    profile: str | None = None
    verbose: bool = False
    output: OutputFormat = OutputFormat.TEXT
    quiet: bool = False


_flags = _CLIFlags()


def emit_cli_commentary(message: str) -> None:
    """Write optional terminal commentary to stderr without using INFO logging."""
    if not _flags.quiet and _flags.output == OutputFormat.TEXT:
        typer.echo(terminal_safe_text(message), err=True)


def emit_cli_outcome(message: str) -> None:
    """Write an essential terminal outcome that quiet mode must not hide."""
    if _flags.output == OutputFormat.TEXT:
        typer.echo(terminal_safe_text(message), err=True)


def stash_cli_flags(profile: str | None, verbose: bool) -> None:
    """Record top-level CLI flags for the lazy profile resolver."""
    _flags.profile = profile
    _flags.verbose = verbose
    _flags.output = OutputFormat.TEXT
    _flags.quiet = False


def get_verbose_flag() -> bool:
    """Return whether --verbose was passed on the top-level CLI."""
    return _flags.verbose


def set_output_flag(value: OutputFormat) -> OutputFormat:
    """Record the active output format; called by the output_option callback."""
    _flags.output = value
    return value


def set_quiet_flag(value: bool) -> bool:
    """Record quiet mode for shared presentation helpers."""
    _flags.quiet = value
    return value


def prompt_home_currency() -> str | None:
    """Ask for a new profile's home currency; ``None`` when headless or skipped."""
    if not get_terminal_policy().interactive:
        return None

    from moneybin.services.currency_service import require_currency
    from moneybin.services.profile_settings_service import suggest_home_currency

    def parse(answer: str) -> str:
        if not answer.strip():
            return ""
        try:
            return require_currency(answer)
        except UserError as e:
            raise typer.BadParameter(str(e)) from e

    suggested = suggest_home_currency()
    answer = typer.prompt(
        "Home currency (such as USD or EUR)"
        if suggested
        else "Home currency (such as USD or EUR; Enter to skip)",
        default=suggested or "",
        show_default=bool(suggested),
        value_proc=parse,
    )
    return answer or None


def get_terminal_policy(
    *, no_pager: bool = False, settings: CLISettings | None = None
) -> TerminalPolicy:
    """Resolve terminal presentation without triggering profile setup or a DB open."""
    from moneybin.cli.terminal import resolve_terminal_policy
    from moneybin.config import (
        CLISettings,
        MoneyBinSettings,
        get_current_profile,
        get_settings,
    )

    if settings is None:
        try:
            get_current_profile(auto_resolve=False)
        except RuntimeError:
            default_profile = (
                _flags.profile
                or os.environ.get("MONEYBIN_PROFILE")
                or get_default_profile()
            )
            settings = (
                MoneyBinSettings(profile=default_profile).cli
                if default_profile is not None
                else CLISettings()
            )
        else:
            settings = get_settings().cli
    return resolve_terminal_policy(
        stdin=sys.stdin,
        stdout=sys.stdout,
        stderr=sys.stderr,
        output="json" if _flags.output == OutputFormat.JSON else "text",
        quiet=_flags.quiet,
        no_pager=no_pager,
        settings=settings,
    )


def require_confirmation(*, yes: bool, output: OutputFormat, prompt: str) -> bool:
    """Return a deliberate terminal choice, refusing unaskable mutations."""
    if yes:
        return True
    if output == OutputFormat.JSON or not get_terminal_policy().interactive:
        raise UserError(
            "Explicit confirmation is required.",
            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
            hint="Re-run with --yes after reviewing the requested change.",
        )
    return typer.confirm(prompt, default=False, err=True)


def rebuild_outdated_models_hook() -> None:
    """Load the rebuild check only once a command opens a database."""
    from moneybin.orchestration.model_rebuild import rebuild_outdated_models

    # stderr, so JSON on stdout stays valid.
    rebuild_outdated_models(announce=lambda message: typer.echo(message, err=True))


def resolve_profile(*, read_only: bool = False, profile_logging: bool = True) -> None:
    """Resolve the active profile and finish CLI setup.

    Invoked lazily via the resolver registered with ``config.py`` the first
    time a command needs settings or the active profile name. Performs the
    full chain — flag → ``MONEYBIN_PROFILE`` env → ``config.yaml`` →
    first-run wizard — then calls ``set_current_profile`` and re-initializes
    observability with profile-specific log files.

    Skipping this work in ``main_callback`` keeps the parent inert so
    leaf-level usage errors (``moneybin logs`` with no stream) and ``--help``
    surface cleanly without spinning up the wizard, log files, or profile
    directories. ``read_only`` refuses first-run initialization.
    """
    from moneybin.config import clear_current_profile

    profile_name = _flags.profile
    source: str | None = None
    if profile_name is not None:
        source = "--profile flag"
    elif env_profile := os.environ.get("MONEYBIN_PROFILE"):
        profile_name = env_profile
        source = "MONEYBIN_PROFILE env var"
    else:
        # Which of the two things `ensure_default_profile` does is decided by
        # whether config.yaml already names an active profile — the same check
        # it makes first. Reading it here is what lets the banner name the
        # source that actually resolved instead of listing both (req 19).
        configured = get_default_profile()
        if read_only:
            if configured is None:
                clear_current_profile()
                raise UserError(
                    "No profile selected. Pass --profile or configure an existing "
                    "default profile first.",
                    code=error_codes.INFRA_SETUP_REQUIRED,
                )
            profile_name = configured
        else:
            try:
                profile_name = ensure_default_profile()
            except KeyboardInterrupt:
                raise typer.Abort() from None
        source = "config.yaml" if configured else "the first-run wizard"

    try:
        set_current_profile(profile_name)
    except ValueError as e:
        raise typer.BadParameter(str(e)) from e

    from moneybin.config import get_base_dir
    from moneybin.utils.user_config import normalize_profile_name

    normalized = normalize_profile_name(profile_name)
    profile_dir = get_base_dir() / "profiles" / normalized
    if not profile_dir.exists():
        if read_only:
            # JSON audit logs must not create a profile that does not exist.
            clear_current_profile()
            raise UserError(
                f"Profile '{normalized}' does not exist. "
                "Run 'moneybin profile list' to see available profiles.",
                code=error_codes.INFRA_SETUP_REQUIRED,
            )
        logger.error(format_cli_failure(f"Profile '{normalized}' does not exist"))
        # Recovery remains visible even when normal CLI diagnostics are hidden.
        typer.echo("Run 'moneybin profile list' to see available profiles", err=True)
        typer.echo(f"Run 'moneybin profile create {normalized}' to create it", err=True)
        raise typer.Exit(1)

    # Registration checks must leave even an incomplete profile untouched.
    # Profile-specific logging creates a logs directory and reads its settings.
    if not profile_logging:
        return
    setup_observability(stream="cli", verbose=_flags.verbose, profile=profile_name)
    logger.info(f"Using profile: {profile_name}")
    if source:
        # INFO keeps the selection provenance in configured file logs; it is
        # terminal-visible only under --verbose. DEBUG would drop it from the
        # file while the root logger is at INFO.
        _profile_source_logger.info(f"Profile resolved from {source}")
