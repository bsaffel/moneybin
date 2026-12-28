"""Log management command for MoneyBin CLI.

Single leaf command for viewing, pruning, and locating log files for the
active profile.
"""

import json
import logging
import re
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Annotated

import typer

from moneybin.cli.output import (
    OutputFormat,
    emit_human_result,
    no_pager_option,
    output_option,
    quiet_option,
)
from moneybin.cli.utils import abort_cli_error, get_terminal_policy
from moneybin.config import get_settings
from moneybin.utils.parsing import parse_duration

logger = logging.getLogger(__name__)


# Matches HumanFormatter "full" variant: "2026-04-21 14:30:00,123 - name - LEVEL - msg"
_LOG_LINE_RE = re.compile(
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3}) - (.+?) - (\w+) - (.*)$"
)

_LEVEL_PRIORITY = {
    "DEBUG": 0,
    "INFO": 1,
    "WARNING": 2,
    "ERROR": 3,
    "CRITICAL": 4,
}

_VALID_STREAMS = ("cli", "mcp", "sqlmesh")


class _LogEntry:
    """A parsed log entry, possibly with continuation lines (tracebacks)."""

    __slots__ = ("timestamp_str", "logger_name", "level", "message", "extra_lines")

    def __init__(
        self,
        timestamp_str: str,
        logger_name: str,
        level: str,
        message: str,
    ) -> None:
        self.timestamp_str = timestamp_str
        self.logger_name = logger_name
        self.level = level
        self.message = message
        self.extra_lines: list[str] = []

    def timestamp(self) -> datetime:
        """Parse the timestamp string into a datetime."""
        return datetime.strptime(self.timestamp_str, "%Y-%m-%d %H:%M:%S,%f")

    def to_text(self) -> str:
        """Reconstruct the original log text."""
        header = (
            f"{self.timestamp_str} - {self.logger_name} - {self.level} - {self.message}"
        )
        if self.extra_lines:
            return header + "\n" + "\n".join(self.extra_lines)
        return header

    def to_dict(self) -> dict[str, str]:
        """Convert to a JSON-serializable dict."""
        d: dict[str, str] = {
            "timestamp": self.timestamp_str,
            "logger": self.logger_name,
            "level": self.level,
            "message": self.message,
        }
        if self.extra_lines:
            d["traceback"] = "\n".join(self.extra_lines)
        return d


def _parse_json_line(line: str) -> _LogEntry | None:
    """Read one JSONFormatter record, or None when the line is not one."""
    if not line.startswith("{"):
        return None
    try:
        record = json.loads(line)
        # JSON records are stamped in UTC, human ones in local time; the time
        # filters compare against local.
        stamp = datetime.fromisoformat(record["timestamp"]).astimezone()
        entry = _LogEntry(
            f"{stamp:%Y-%m-%d %H:%M:%S},{stamp.microsecond // 1000:03d}",
            record["logger"],
            record["level"],
            record["message"],
        )
    except (ValueError, KeyError, TypeError):
        return None
    if exception := record.get("exception"):
        entry.extra_lines = str(exception).splitlines()
    return entry


def _parse_log_lines(lines: list[str]) -> list[_LogEntry]:
    """Parse raw human- or JSON-format log lines into structured entries.

    Lines that match neither format (e.g. traceback continuations) are
    attached to the preceding entry.
    """
    entries: list[_LogEntry] = []
    for line in lines:
        m = _LOG_LINE_RE.match(line)
        if m:
            entries.append(_LogEntry(m.group(1), m.group(2), m.group(3), m.group(4)))
        elif entry := _parse_json_line(line):
            entries.append(entry)
        elif entries:
            entries[-1].extra_lines.append(line)
    return entries


def _filter_entries(
    entries: list[_LogEntry],
    *,
    level: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    pattern: re.Pattern[str] | None = None,
) -> list[_LogEntry]:
    """Filter parsed log entries by level, time bounds, and/or pattern."""
    min_priority = _LEVEL_PRIORITY.get(level.upper(), 0) if level else 0
    result: list[_LogEntry] = []
    for entry in entries:
        entry_priority = _LEVEL_PRIORITY.get(entry.level, 0)
        if entry_priority < min_priority:
            continue
        if since and entry.timestamp() < since:
            continue
        if until and entry.timestamp() > until:
            continue
        if pattern and not pattern.search(entry.message):
            if not any(pattern.search(line) for line in entry.extra_lines):
                continue
        result.append(entry)
    return result


def _tail_file(path: Path, n: int, block_size: int = 8192) -> list[str]:
    """Read the last n lines of a file without loading it entirely into memory."""
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        if size == 0:
            return []

        data = b""
        pos = size
        while pos > 0 and data.count(b"\n") <= n:
            step = min(block_size, pos)
            pos -= step
            f.seek(pos)
            data = f.read(step) + data

        lines = data.decode(errors="replace").splitlines()
        return lines[-n:]


def _find_log_files(log_dir: Path, stream: str) -> list[Path]:
    """Find log files for the given stream, sorted newest first."""
    return sorted(
        log_dir.glob(f"{stream}_*.log"),
        key=lambda p: p.name,
        reverse=True,
    )


def _parse_time_bound(value: str) -> datetime:
    """Parse --since/--until: accepts a duration ('5m') or ISO-8601 timestamp."""
    try:
        delta = parse_duration(value)
        return datetime.now() - delta
    except ValueError:
        pass
    try:
        # Replace (not strip) the `Z` suffix with `+00:00` so
        # `fromisoformat` yields a tz-aware datetime; `rstrip("Z")`
        # would silently drop the offset and produce a naive value
        # that the `tzinfo` guard below couldn't recognize.
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as e:
        raise ValueError(
            f"--since/--until must be a duration (5m, 1h, 7d) "
            f"or ISO-8601 timestamp; got '{value}'"
        ) from e
    if parsed.tzinfo is not None:
        # Convert tz-aware input to naive local time so comparisons against
        # the naive datetimes parsed out of log lines (which are written in
        # local time by the log formatters) reference the same instant.
        # Naive stripping (`.replace(tzinfo=None)`) would silently drop the
        # offset and shift the cutoff by the offset's magnitude.
        parsed = parsed.astimezone().replace(tzinfo=None)
    return parsed


@dataclass
class _PruneOutcome:
    """The completed and failed portions of one filesystem prune request."""

    removed: list[tuple[Path, int | None]] = field(default_factory=list)
    failures: list[tuple[Path, str]] = field(default_factory=list)

    @property
    def regular_file_bytes(self) -> int:
        """Logical regular-file sizes, not physical space reclaimed."""
        return sum(size for _, size in self.removed if size is not None)

    @property
    def regular_file_count(self) -> int:
        return sum(1 for _, size in self.removed if size is not None)

    @property
    def symlink_count(self) -> int:
        return sum(1 for _, size in self.removed if size is None)


def _render_prune_outcome(outcome: _PruneOutcome, *, dry_run: bool) -> None:
    """Print the prune receipt from actual filesystem outcomes."""
    if not outcome.removed and not outcome.failures:
        text = "No log files matched the requested age.\n"
    else:
        action = "Prune preview" if dry_run else "Prune complete"
        if outcome.failures and not dry_run:
            action = "Prune partially completed" if outcome.removed else "Prune failed"
        lines = [action]
        if outcome.regular_file_count:
            verb = "Selected" if dry_run else "Removed"
            lines.append(f"{verb} regular files: {outcome.regular_file_count:,}")
            lines.append(
                f"Removed file sizes: {outcome.regular_file_bytes} bytes "
                "(logical sizes; not reclaimed disk space)"
            )
        if outcome.symlink_count:
            verb = "Selected" if dry_run else "Removed"
            lines.append(f"{verb} symlinks: {outcome.symlink_count:,}")
        for path, _ in outcome.removed:
            lines.append(f"  {path.name}")
        if outcome.failures:
            lines.append(f"Failed: {len(outcome.failures):,} file(s)")
            lines.extend(
                f"  {path.name}: {reason}" for path, reason in outcome.failures
            )
        text = "\n".join(lines) + "\n"
    emit_human_result(
        text,
        policy=get_terminal_policy(no_pager=True),
        finite_read=False,
        no_pager=True,
        receipt=True,
    )


def _prune_json_payload(outcome: _PruneOutcome, *, dry_run: bool) -> dict[str, object]:
    """Build the machine-readable prune receipt from filesystem outcomes."""
    completed = [
        {"path": path.name, "size_bytes": size} for path, size in outcome.removed
    ]
    return {
        "dry_run": dry_run,
        "selected" if dry_run else "removed": completed,
        "failures": [
            {"path": path.name, "reason": reason} for path, reason in outcome.failures
        ],
    }


def _do_prune(
    log_dir: Path, older_than: str, *, dry_run: bool, output: OutputFormat
) -> _PruneOutcome:
    try:
        delta = parse_duration(older_than)
    except ValueError as e:
        abort_cli_error(e, output=output, exit_code=2, cli_actor="logs")

    cutoff = datetime.now() - delta
    if not log_dir.exists():
        return _PruneOutcome()

    outcome = _PruneOutcome()
    # Mirror `_find_log_files` and scope to *.log only. Path.is_file() and
    # stat() deliberately follow symlinks, so a qualifying log symlink is
    # unlinked as a link under the command's existing predicate.
    for log_file in log_dir.glob("*.log"):
        try:
            if not log_file.is_file():
                continue
            stat = log_file.stat()
            if datetime.fromtimestamp(stat.st_mtime) >= cutoff:
                continue
            logical_size = None if log_file.is_symlink() else stat.st_size
            if not dry_run:
                log_file.unlink()
            outcome.removed.append((log_file, logical_size))
        except OSError as error:
            outcome.failures.append((log_file, str(error)))
    return outcome


def _emit_log_view(text: str, *, no_pager: bool, live_follow: bool = False) -> None:
    """Render one complete, safely literal log answer through the shared boundary."""
    emit_human_result(
        text,
        policy=get_terminal_policy(no_pager=no_pager),
        finite_read=True,
        no_pager=no_pager,
        live_follow=live_follow,
    )


def _do_view(
    *,
    log_dir: Path,
    stream: str,
    follow: bool,
    lines: int,
    level: str | None,
    since: str | None,
    until: str | None,
    grep: str | None,
    output: OutputFormat,
    quiet: bool,
    no_pager: bool,
) -> None:
    if level and level.upper() not in _LEVEL_PRIORITY:
        abort_cli_error(
            ValueError(
                f"Unknown level '{level}'. Choose from: {', '.join(_LEVEL_PRIORITY)}"
            ),
            output=output,
            exit_code=2,
            cli_actor="logs",
        )

    since_dt: datetime | None = None
    if since:
        try:
            since_dt = _parse_time_bound(since)
        except ValueError as e:
            abort_cli_error(e, output=output, exit_code=2, cli_actor="logs")

    until_dt: datetime | None = None
    if until:
        try:
            until_dt = _parse_time_bound(until)
        except ValueError as e:
            abort_cli_error(e, output=output, exit_code=2, cli_actor="logs")

    grep_pattern: re.Pattern[str] | None = None
    if grep:
        try:
            grep_pattern = re.compile(grep)
        except re.error as e:
            abort_cli_error(
                ValueError(str(e)),
                output=output,
                exit_code=2,
                cli_actor="logs",
                message=f"Invalid regex pattern: {e}",
            )

    if not log_dir.exists():
        if output == OutputFormat.JSON:
            typer.echo("[]")
            return
        _emit_log_view(
            f"Logs · {stream}\n\nNo log directory found: {log_dir}\n",
            no_pager=no_pager,
            live_follow=follow,
        )
        return

    log_files = _find_log_files(log_dir, stream)
    if not log_files:
        if output == OutputFormat.JSON:
            typer.echo("[]")
            return
        _emit_log_view(
            f"Logs · {stream}\n\nNo log files found for stream '{stream}' in {log_dir}\n",
            no_pager=no_pager,
            live_follow=follow,
        )
        return

    has_filters = bool(
        level or since_dt or until_dt or grep_pattern or output == OutputFormat.JSON
    )
    if has_filters:
        read_lines = lines * 10 if (level or grep_pattern) else lines
        raw_lines = _tail_file(log_files[0], read_lines)
        entries = _parse_log_lines(raw_lines)
        filtered = _filter_entries(
            entries,
            level=level,
            since=since_dt,
            until=until_dt,
            pattern=grep_pattern,
        )
        filtered = filtered[-lines:]
        if output == OutputFormat.JSON:
            # Not `render_or_json`: the effective control for log content is
            # write-time — the no-PII log policy.
            # `redact_typed` is type-driven and cannot mask free text after the
            # fact, so enveloping this would add shape without adding masking.
            typer.echo(json.dumps([e.to_dict() for e in filtered], indent=2))
        else:
            scope = f"Logs · {stream} · requested line cap {lines}"
            if level or grep_pattern:
                scope += f" · searched last {read_lines} candidate lines"
            if grep:
                scope += f" · grep={grep}"
            content = "\n".join(entry.to_text() for entry in filtered)
            if not content:
                content = "No log entries match the requested filters."
            _emit_log_view(
                f"{scope}\n\n{content}\n",
                no_pager=no_pager,
                live_follow=follow,
            )
    else:
        raw_lines = _tail_file(log_files[0], lines)
        content = "\n".join(raw_lines)
        if not content:
            content = "No log lines in the requested scope."
        _emit_log_view(
            f"Logs · {stream} · requested line cap {lines}\n\n{content}\n",
            no_pager=no_pager,
            live_follow=follow,
        )

    if follow:
        if not quiet:
            typer.echo("--- Following (Ctrl+C to stop) ---")
        try:
            with open(log_files[0], encoding="utf-8") as f:
                f.seek(0, 2)
                while True:
                    raw_line = f.readline()
                    if raw_line:
                        typer.echo(raw_line.rstrip())
                    else:
                        time.sleep(0.5)
        except KeyboardInterrupt:
            pass


def logs_command(
    stream: Annotated[
        str | None,
        typer.Argument(
            help="Log stream to view: cli, mcp, sqlmesh. Required unless "
            "--print-path or --prune is used.",
        ),
    ] = None,
    follow: Annotated[
        bool, typer.Option("-f", "--follow", help="Follow log output")
    ] = False,
    lines: Annotated[
        int, typer.Option("-n", "--lines", help="Number of lines to show")
    ] = 20,
    level: Annotated[
        str | None,
        typer.Option(
            "--level",
            help="Minimum log level: DEBUG, INFO, WARNING, ERROR, CRITICAL",
        ),
    ] = None,
    since: Annotated[
        str | None,
        typer.Option(
            "--since",
            help=(
                "Time window or absolute timestamp "
                "(e.g., 5m, 1h, 7d, 2026-04-01T00:00:00)"
            ),
        ),
    ] = None,
    until: Annotated[
        str | None,
        typer.Option(
            "--until",
            help="Upper time bound: duration ago or absolute timestamp",
        ),
    ] = None,
    grep: Annotated[
        str | None,
        typer.Option("--grep", help="Regex pattern to filter log messages"),
    ] = None,
    output: OutputFormat = output_option,
    quiet: bool = quiet_option,
    print_path: Annotated[
        bool,
        typer.Option(
            "--print-path",
            help="Print the log directory and exit (no stream required)",
        ),
    ] = False,
    prune: Annotated[
        bool,
        typer.Option(
            "--prune",
            help="Delete old log files instead of viewing (no stream required)",
        ),
    ] = False,
    older_than: Annotated[
        str | None,
        typer.Option(
            "--older-than",
            help="With --prune: delete logs older than this duration (e.g., 30d)",
        ),
    ] = None,
    dry_run: Annotated[
        bool,
        typer.Option("--dry-run", help="With --prune: show what would be deleted"),
    ] = False,
    no_pager: bool = no_pager_option,
) -> None:
    """View, prune, or locate MoneyBin log files for the active profile."""
    # Argument validation runs before any profile-dependent work so a bare
    # `moneybin logs` exits with a clean usage error (docker/kubectl style)
    # instead of triggering the first-run wizard or hitting profile-load
    # errors. Pairs with `_logs_bare_invocation` in cli/main.py, which keeps
    # the parent callback inert in this case.
    if stream is None and not print_path and not prune:
        typer.echo(
            "Error: Missing argument 'STREAM'. Pick one of: "
            f"{', '.join(_VALID_STREAMS)}",
            err=True,
        )
        raise typer.Exit(2)

    settings = get_settings()
    log_dir = settings.logging.log_file_path.parent

    # `--print-path` is a side-effect-free path lookup; short-circuit before
    # `--prune` / stream validation so wrappers that always append other
    # flags (e.g., `--prune --older-than 30d`) don't fail when combined
    # with `--print-path`.
    if print_path:
        typer.echo(str(log_dir))
        return

    if prune and not older_than:
        typer.echo("Error: --prune requires --older-than DURATION", err=True)
        raise typer.Exit(2)

    if not prune and stream is not None and stream.lower() not in _VALID_STREAMS:
        typer.echo(
            f"Error: Unknown stream '{stream}'. Choose from: "
            f"{', '.join(_VALID_STREAMS)}",
            err=True,
        )
        raise typer.Exit(2)

    if prune:
        # older_than presence enforced by guard above; type narrows here.
        assert older_than is not None  # noqa: S101  # type-narrowing aid
        outcome = _do_prune(log_dir, older_than, dry_run=dry_run, output=output)
        if output == OutputFormat.JSON:
            typer.echo(
                json.dumps(_prune_json_payload(outcome, dry_run=dry_run), indent=2)
            )
        else:
            _render_prune_outcome(outcome, dry_run=dry_run)
        if outcome.failures:
            raise typer.Exit(1)
        return

    # stream presence and validity enforced by guards above; type narrows here.
    assert stream is not None  # noqa: S101  # type-narrowing aid

    _do_view(
        log_dir=log_dir,
        stream=stream.lower(),
        follow=follow,
        lines=lines,
        level=level,
        since=since,
        until=until,
        grep=grep,
        output=output,
        quiet=quiet,
        no_pager=no_pager,
    )


logs_command_app = typer.Typer(
    name="logs",
    help="View, prune, or locate MoneyBin log files for the active profile.",
    invoke_without_command=False,
    add_completion=False,
)
logs_command_app.command()(logs_command)
