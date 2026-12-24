"""Filesystem-state-as-API import inbox.

Wraps ImportService.import_file() with a watched-folder UX:
files dropped in <inbox_root>/<profile>/inbox/ are drained on demand,
moved to processed/YYYY-MM/ on success, pending/YYYY-MM/ + .pending.yml
sidecar when the import surfaces confirmation_required (first-encounter
unknown layout — the user runs ``moneybin import confirm <pending-path>``
to ratify), or failed/YYYY-MM/ + .error.yml sidecar on any other failure.
See docs/specs/smart-import-inbox.md.
"""

from __future__ import annotations

import contextlib
import logging
import os
import platform
import re
import shlex
import time
from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import quote, unquote

import duckdb
import yaml

from moneybin import error_codes
from moneybin.config import MoneyBinSettings
from moneybin.database import Database
from moneybin.errors import UserError, permission_advice
from moneybin.extractors.account_identity import account_handle
from moneybin.metrics.registry import (
    INBOX_SYNC_DURATION_SECONDS,
    INBOX_SYNC_TOTAL,
)
from moneybin.repositories.account_names_repo import AccountNamesRepo
from moneybin.repositories.import_log_repo import ImportLogRepo, ImportOutcome
from moneybin.services.account_resolution_types import AccountProposalDict
from moneybin.services.import_service import (
    ImportResult,
    ImportService,
    PDFNeedsExtractionError,
    PDFNoTablesError,
    channel_honors_new_account,
    honors_new_account,
    rekey_bare_proposals_for_path,
)
from moneybin.services.refresh_outcome import RefreshStepOutcome

logger = logging.getLogger(__name__)

_DIR_MODE = 0o700
_FILE_MODE = 0o600
# Every directory `ensure_layout` creates under <inbox_root>/<profile>/.
INBOX_LAYOUT: tuple[str, ...] = ("inbox", "processed", "failed", "pending")
_OUTCOME_DIRS: tuple[Literal["processed", "failed", "pending"], ...] = (
    "processed",
    "failed",
    "pending",
)
_STAGING_PREFIX = "staging-"
_ACCOUNT_SLUG_RE = re.compile(r"^[a-zA-Z0-9_-]+$")
_YEAR_MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
# Cap exception message length in sidecars so unfiltered exception text can't
# leak large amounts of PII (paths, parsed rows).
_SIDECAR_MESSAGE_MAX = 200
# Defensive cap on filename collision suffixes (-1, -2, ...). Practical
# imports never reach this; the bound just makes the loop terminate.
_MAX_FILENAME_COLLISIONS = 9999

# Substring → (error_code, stage) for ValueError messages from ImportService.
# Notes on retired patterns:
#   "low_confidence_mapping" — removed in the smart-import-confirm spec;
#     _import_tabular now raises ImportConfirmationRequiredError, intercepted
#     by _sync_one before _handle_failure ever runs.
#   "Single-account files require" (account-name error code) — removed; bare
#     single-account imports now raise ImportConfirmationRequiredError with
#     reason="account_confirmation" and are routed to pending/, not failed/.
_VALUE_ERROR_PATTERNS: tuple[tuple[str, str, str], ...] = (
    ("Unsupported file type", "unsupported_file_type", "detect_file_type"),
    ("No data rows found", "empty_file", "read_file"),
    ("Transform failed", "transform_error", "transform"),
    ("File already imported", "duplicate_file", "detect_duplicate"),
)

# Failure codes that mean unsupported when the attempt wrote no log row.
_UNSUPPORTED_CODES = frozenset({
    "unsupported_file_type",
    error_codes.IMPORT_PDF_NO_TEXT_LAYER,
    error_codes.IMPORT_PDF_NO_TABLES,
})
# Outcomes that file under processed/.
_SUCCESS_OUTCOMES: frozenset[ImportOutcome] = frozenset({"imported", "kept_as_tables"})


def _row_fields(outcome: ImportOutcome, row_count: int) -> dict[str, object]:
    """The outcome fields every drain entry carries."""
    return {
        "outcome": outcome,
        "row_count": row_count,
        "row_kind": "table_rows" if outcome == "kept_as_tables" else "transactions",
    }


def _created_accounts_field(import_result: ImportResult) -> dict[str, object]:
    """``accounts_created`` for an entry; omitted when the import minted none."""
    if not import_result.accounts_created:
        return {}
    return {
        "accounts_created": [
            {"account_id": a.account_id, "account_name": a.account_name}
            for a in import_result.accounts_created
        ]
    }


def _sign_sidecar_actions(
    moved_path: Path, *, proposed_sign: str | None, prior_sign: str | None
) -> list[str]:
    """The honest recoveries for a sign gate, written into the pending sidecar.

    Third rendering of the same decision (CLI ``_sign_recovery_commands``, MCP
    ``_sign_confirm_actions``, here), so it branches on ``prior_sign`` the same
    way they do: the credit-card question is only accurate for a first-contact
    inference, where the proposal is always ``negative_is_income``. A self-healed
    recipe can re-derive to either polarity, and the card framing would then name
    the wrong direction and leave no command that keeps the convention in force.
    """
    from moneybin.services.import_confirmation import (
        sign_convention_effect,
    )

    quoted = shlex.quote(str(moved_path))
    if prior_sign is None:
        return [
            f"If it IS a credit card: moneybin import files {quoted} "
            "--confirm (records charges as expenses, payments as credits).",
            f"If it is NOT a credit card: moneybin import files "
            f"{quoted} --sign negative_is_expense (records amounts "
            "exactly as printed).",
        ]
    accepted = proposed_sign or "the re-derived convention"
    return [
        f"Accept the change — {sign_convention_effect(accepted)}: "
        f"moneybin import files {quoted} --confirm.",
        f"Keep the previous convention — {sign_convention_effect(prior_sign)}: "
        f"moneybin import files {quoted} --sign {prior_sign}.",
    ]


class InboxBusyError(Exception):
    """Another sync is in progress for this profile."""


@dataclass
class InboxSyncResult:
    """Outcome of an inbox sync run, bucketed by per-file disposition.

    ``processed``, ``failed`` and ``pending`` entries all carry ``outcome``,
    ``row_count`` and ``row_kind``, matching the file's ``app.import_log`` row.

    Transform fields surface end-of-batch hook state so callers can render
    "rebuilt core tables" / "transform failed" in the same response that
    enumerates the per-file moves.
    """

    processed: list[dict[str, object]] = field(default_factory=list)
    failed: list[dict[str, object]] = field(default_factory=list)
    pending: list[dict[str, object]] = field(default_factory=list)
    skipped: list[dict[str, object]] = field(default_factory=list)
    ignored: list[dict[str, object]] = field(default_factory=list)
    transforms_applied: bool = False
    transforms_duration_seconds: float | None = None
    transforms_error: str | None = None
    # The drain's closing refresh runs the matcher, which can reverse a
    # transfer the user accepted. Nobody watches a watched folder, so this is
    # the surface where an undisclosed reversal would sit longest.
    transfers_retired: int = 0
    # And the same argument for the rest of that refresh: it runs a categorizer,
    # an identity pass and a network rate backfill too, none of which
    # `transforms_error` above reports. None means no refresh ran.
    refresh_steps: RefreshStepOutcome | None = None


@dataclass
class InboxListResult:
    """Dry-run preview of what an inbox sync would touch."""

    would_process: list[dict[str, object]] = field(default_factory=list)
    ignored: list[dict[str, object]] = field(default_factory=list)


class InboxService:
    """Filesystem-state-as-API import inbox; see module docstring."""

    def __init__(self, db: Database | None, settings: MoneyBinSettings) -> None:
        """Bind the inbox service to settings; db is required only for sync()."""
        self._db = db
        self._settings = settings

    @classmethod
    def for_active_profile(cls) -> InboxService:
        """Construct an InboxService against the active profile with a live DB."""
        from moneybin.config import get_settings
        from moneybin.database import get_database

        return cls(db=get_database(read_only=False), settings=get_settings())

    @classmethod
    def for_active_profile_no_db(cls) -> InboxService:
        """Construct an InboxService for read-only filesystem operations.

        Skips opening the encrypted database so `enumerate()` and `path` work
        during onboarding/recovery flows when the DB is locked or its key is
        unavailable. Calling sync() on this instance raises.
        """
        from moneybin.config import get_settings

        return cls(db=None, settings=get_settings())

    @property
    def root(self) -> Path:
        """Per-profile inbox root: <inbox_root>/<profile>/."""
        return self._settings.profile_inbox_dir

    @property
    def inbox_dir(self) -> Path:
        """Drop-zone where users place files awaiting import."""
        return self.root / "inbox"

    @property
    def processed_dir(self) -> Path:
        """Archive root for successfully imported files."""
        return self.root / "processed"

    @property
    def failed_dir(self) -> Path:
        """Quarantine root for files whose import raised."""
        return self.root / "failed"

    @property
    def pending_dir(self) -> Path:
        """Holding root for files awaiting `moneybin import confirm`."""
        return self.root / "pending"

    @property
    def lock_path(self) -> Path:
        """Path to the per-profile lockfile."""
        return self.root / ".inbox.lock"

    @contextlib.contextmanager
    def acquire_lock(self) -> Generator[None, None, None]:
        """Hold an exclusive flock on .inbox.lock for the duration of the block."""
        # Lazy import: fcntl is Unix-only. Importing at module load would make
        # the entire CLI fail to start on Windows, since import_inbox is imported
        # during command dispatch. Deferring keeps non-inbox commands portable;
        # `inbox sync` itself remains Unix-only (see spec).
        import fcntl

        self.ensure_layout()
        # Open with explicit 0o600 so the lockfile is owner-only even if umask
        # would have produced 0644. Parent dir is 0700 already; this is
        # defense-in-depth per privacy-data-protection.md.
        fd = os.open(
            str(self.lock_path),
            os.O_WRONLY | os.O_CREAT | os.O_APPEND,
            _FILE_MODE,
        )
        fh = os.fdopen(fd, "a")  # contextmanager handles close
        try:
            try:
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as e:
                raise InboxBusyError(
                    "Another sync is in progress for this profile."
                ) from e
            try:
                yield
            finally:
                fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
        finally:
            fh.close()

    def ensure_layout(self) -> None:
        """Create <root>/{inbox,processed,failed,pending}/ with 0700 perms (idempotent)."""
        for d in (self.root, *(self.root / name for name in INBOX_LAYOUT)):
            d.mkdir(parents=True, exist_ok=True, mode=_DIR_MODE)
            # mkdir's mode is masked by umask on creation; chmod fixes existing dirs too.
            d.chmod(_DIR_MODE)

    def enumerate(self) -> InboxListResult:
        """Walk the inbox one level deep and classify each entry.

        Sync only acts on regular files in inbox/ root or in inbox/<one-subfolder>/.
        Hidden files, symlinks, and entries deeper than one level are ignored
        (returned with a reason) so the caller can show the user what was skipped.
        """
        self.ensure_layout()
        result = InboxListResult()
        for entry in sorted(self.inbox_dir.iterdir()):
            self._classify(entry, account_hint=None, result=result)
        return result

    def _classify(
        self,
        entry: Path,
        *,
        account_hint: str | None,
        result: InboxListResult,
    ) -> None:
        """Bucket a single entry into would_process or ignored based on type/depth."""
        rel = entry.relative_to(self.inbox_dir).as_posix()
        if entry.name.startswith("."):
            result.ignored.append({"path": rel, "reason": "hidden_file"})
            return
        if entry.is_symlink():
            result.ignored.append({"path": rel, "reason": "symlink"})
            return
        if entry.is_file():
            result.would_process.append({"filename": rel, "account_hint": account_hint})
            return
        if entry.is_dir():
            if account_hint is not None:
                result.ignored.append({"path": rel, "reason": "nested_subfolder"})
                return
            if not _ACCOUNT_SLUG_RE.match(entry.name):
                # Refuse to forward arbitrary folder names downstream as account hints.
                for child in sorted(entry.iterdir()):
                    child_rel = child.relative_to(self.inbox_dir).as_posix()
                    result.ignored.append({
                        "path": child_rel,
                        "reason": "invalid_account_slug",
                    })
                return
            for child in sorted(entry.iterdir()):
                self._classify(child, account_hint=entry.name, result=result)
            return
        result.ignored.append({"path": rel, "reason": "not_regular_file"})

    def move_to_outcome(
        self,
        src: Path,
        *,
        outcome: Literal["processed", "failed", "pending"],
        year_month: str,
    ) -> Path:
        """Atomic two-step move: src → outcome/staging-name → outcome/YYYY-MM/name."""
        if not _YEAR_MONTH_RE.fullmatch(year_month):
            raise ValueError(f"year_month must be YYYY-MM, got {year_month!r}")
        outcome_root = self.root / outcome
        # Encode subfolder context so crash recovery restores files under their
        # original <account-slug>/ subfolder instead of dropping to inbox root.
        encoded_name = self._encode_staging_name(src)
        staging = self._next_available_path(
            outcome_root / f"{_STAGING_PREFIX}{encoded_name}"
        )
        src.rename(staging)

        dest_dir = outcome_root / year_month
        dest_dir.mkdir(parents=True, exist_ok=True, mode=_DIR_MODE)
        dest_dir.chmod(_DIR_MODE)  # mkdir's mode is masked by umask
        final = self._next_available_path(dest_dir / src.name)
        staging.rename(final)
        return final

    def archive_confirmed_file(self, path: Path) -> Path | None:
        """Archive a confirmed pending file to processed/ and drop its sidecar.

        Completes the pending-file lifecycle after a successful ``import
        confirm``, the same way :meth:`sync` archives inbox files on success.
        No-ops (returns ``None``) when ``path`` is not inside the pending
        bucket — a file passed directly to ``import_files`` that triggered
        confirmation never entered the inbox buckets, so there is nothing to
        archive — or when the file has already been moved.
        """
        if not path.resolve().is_relative_to(self.pending_dir.resolve()):
            return None
        if not path.exists():
            return None
        # Preserve the file's existing YYYY-MM bucket; fall back to the current
        # month if it sat directly under pending/ with no month subdir.
        parent_name = path.parent.name
        year_month = (
            parent_name
            if _YEAR_MONTH_RE.fullmatch(parent_name)
            else datetime.now(UTC).strftime("%Y-%m")
        )
        # Move with a single direct rename, NOT via move_to_outcome: that
        # helper encodes an inbox-relative staging name for crash recovery, but
        # `path` lives under pending/, not inbox/. A leftover
        # processed/staging-<name> would be decoded by recover_staging() as an
        # inbox file and resurrected into inbox/ for re-import. A plain rename
        # is atomic on one filesystem, so a crash leaves the file in pending/
        # or at its destination — never a staging marker recovery misreads.
        #
        # The import already committed by the time we archive — this is
        # best-effort cleanup, so a move failure must not surface as an import
        # failure. Move first, then drop the now-derived sidecar, so a failed
        # move never orphans it.
        dest_dir = self.root / "processed" / year_month
        try:
            dest_dir.mkdir(parents=True, exist_ok=True, mode=_DIR_MODE)
            dest_dir.chmod(_DIR_MODE)  # mkdir's mode is masked by umask
            moved = self._next_available_path(dest_dir / path.name)
            path.rename(moved)
        except OSError as move_err:
            logger.warning(
                f"Could not archive confirmed pending file to processed/: "
                f"{move_err.__class__.__name__}"
            )
            return None
        # Sidecar removal is best-effort too: the import has committed and the
        # file already moved, so a locked/transient sidecar must not surface as
        # an import failure. A stale sidecar is harmless — its data file is gone
        # from pending/, so it cannot drive a re-confirm loop.
        try:
            path.with_name(path.name + ".pending.yml").unlink(missing_ok=True)
        except OSError as unlink_err:
            logger.warning(
                f"Could not remove confirmed pending sidecar: "
                f"{unlink_err.__class__.__name__}"
            )
        return moved

    def _encode_staging_name(self, src: Path) -> str:
        """Reversibly encode src's inbox-relative path into a flat filename.

        Uses URL-encoding so any byte (including '/') round-trips exactly.
        Matters for filenames containing the encoded separator natively
        (e.g. `bank__may.csv`), which a non-bijective scheme would mangle
        on crash recovery.
        """
        try:
            rel = src.relative_to(self.inbox_dir).as_posix()
        except ValueError:
            rel = src.name
        return quote(rel, safe="")

    def recover_staging(self) -> list[Path]:
        """Move leftover staging-* files in outcome roots back to inbox/."""
        self.ensure_layout()
        recovered: list[Path] = []
        for outcome in _OUTCOME_DIRS:
            outcome_root = self.root / outcome
            if not outcome_root.exists():
                continue
            for entry in outcome_root.iterdir():
                if not entry.is_file():
                    continue
                if not entry.name.startswith(_STAGING_PREFIX):
                    continue
                encoded = entry.name[len(_STAGING_PREFIX) :]
                rel_path = unquote(encoded)
                dest_candidate = self.inbox_dir / rel_path
                # Defense-in-depth: even with reversible encoding, refuse any
                # decoded path that escapes inbox_dir (e.g., crafted "../../").
                inbox_root = self.inbox_dir.resolve()
                if not dest_candidate.resolve().is_relative_to(inbox_root):
                    logger.warning(
                        f"Skipping staging file with unsafe decoded path: "
                        f"{entry.name!r}"
                    )
                    continue
                dest_candidate.parent.mkdir(parents=True, exist_ok=True, mode=_DIR_MODE)
                dest_candidate.parent.chmod(_DIR_MODE)  # mkdir's mode masked by umask
                dest = self._next_available_path(dest_candidate)
                entry.rename(dest)
                recovered.append(dest)
                logger.info(f"Recovered staging file → {dest.relative_to(self.root)}")
        return recovered

    @staticmethod
    def _next_available_path(candidate: Path) -> Path:
        """Append -1, -2, ... before the suffix until we find a free name."""
        if not candidate.exists():
            return candidate
        stem = candidate.stem
        suffix = candidate.suffix
        for i in range(1, _MAX_FILENAME_COLLISIONS + 1):
            attempt = candidate.with_name(f"{stem}-{i}{suffix}")
            if not attempt.exists():
                return attempt
        raise RuntimeError(
            f"Too many filename collisions for {candidate.name!r} "
            f"(>{_MAX_FILENAME_COLLISIONS})"
        )

    def sync(
        self,
        year_month: str | None = None,
        *,
        refresh: bool = True,
    ) -> InboxSyncResult:
        """Drain the inbox: import each eligible file and move it.

        Per-file imports run with ``refresh=False`` so the refresh pipeline
        runs once at end-of-batch instead of N times. When at least one
        OFX or tabular import returned, :func:`moneybin.orchestration.refresh.refresh`
        is invoked once and the SQLMesh-step timing/error fields land in
        the result.
        """
        from moneybin.orchestration.refresh import (
            refresh as run_refresh,
        )
        from moneybin.orchestration.refresh import (
            step_outcome,
        )

        if self._db is None:
            raise RuntimeError("InboxService.sync() requires a database connection")
        ym = year_month or datetime.now(UTC).strftime("%Y-%m")
        try:
            with self.acquire_lock():
                self.recover_staging()
                listing = self.enumerate()
                result = InboxSyncResult(ignored=list(listing.ignored))
                if listing.ignored:
                    INBOX_SYNC_TOTAL.labels(outcome="ignored").inc(len(listing.ignored))
                importer = ImportService(self._db)
                t0 = time.monotonic()
                any_transformable = False
                for item in listing.would_process:
                    if self._sync_one(
                        item, importer=importer, year_month=ym, result=result
                    ):
                        any_transformable = True
                # Mirror ImportService.import_files: skip the refresh when
                # nothing transformable landed.
                if refresh and any_transformable:
                    refresh_result = run_refresh(self._db)
                    result.transforms_applied = refresh_result.applied
                    result.transforms_duration_seconds = refresh_result.duration_seconds
                    result.transforms_error = refresh_result.error
                    result.transfers_retired = refresh_result.transfers_retired
                    result.refresh_steps = step_outcome(refresh_result)
                INBOX_SYNC_DURATION_SECONDS.observe(time.monotonic() - t0)
                return result
        except InboxBusyError:
            INBOX_SYNC_TOTAL.labels(outcome="skipped").inc()
            return InboxSyncResult(skipped=[{"reason": "inbox_busy"}])

    def _sync_one(
        self,
        item: dict[str, object],
        *,
        importer: ImportService,
        year_month: str,
        result: InboxSyncResult,
    ) -> bool:
        """Import one inbox item and file it by its outcome.

        Returns True when rows landed that the end-of-batch refresh must see.

        Refresh is deferred: passed ``refresh=False`` here so the whole
        batch runs the pipeline once at the end of :meth:`sync` instead of
        per-file.
        """
        rel_filename = str(item["filename"])
        account_hint = item["account_hint"]
        src = self.inbox_dir / rel_filename
        # Local import: the inbox catch-all must distinguish
        # confirmation_required (pending bucket, recoverable) from other
        # failures (failed bucket, error sidecar). The exception type is
        # defined in the same package, no cycle risk.
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
        )

        # Inbox sync is an unattended background path — the caller is the
        # scheduler/agent, not a human at a CLI. actor_kind=agent lets tabular
        # self-accept (gated by ImportSettings) and surfaces unknown tabular
        # layouts to the recoverable pending bucket.
        #
        # PDF is the exception: the bridge needs a *live* agent to actively
        # extract the document, which a background drain doesn't have. So PDFs
        # stay actor_kind=human, and unattended=True below sends a
        # bridge-eligible one to failed/ with a needs-extraction sidecar.
        actor_kind: Literal["human", "agent"] = (
            "human" if src.suffix.lower() == ".pdf" else "agent"
        )
        # The subfolder name is a filing convention, not a caller signal, so it
        # only rides along where the channel honors it. A label is
        # tabular-only, and `reject_unhonored_account_signals` refuses it
        # elsewhere — correctly, for a flag someone typed, but that refusal
        # would file a valid OFX or PDF under failed/ for sitting in a folder.
        # The sidecar recommends this very layout as a recovery, so it has to
        # work on every channel.
        hint = account_hint if isinstance(account_hint, str) else None
        source_files = (str(src), str(src.resolve()))
        logged_before = self._source_outcomes(source_files)
        try:
            # Inside the guard, not before it: honors_new_account routes
            # through _detect_file_type, whose OFX sniff re-raises a read error
            # rather than guessing from a suffix it could not verify. Asked
            # above this try, one locked file would abort the whole drain
            # instead of failing alone — and draining unattended is the point.
            if hint is not None and not honors_new_account(src):
                # The suffix, never rel_filename: that path carries the account
                # folder the user named, and this is a persistent log.
                logger.info(
                    "Inbox folder hint not applicable to this file type, "
                    f"importing without it ({src.suffix.lstrip('.') or 'unknown'})"
                )
                hint = None
            import_result = importer.import_file(
                str(src),
                refresh=False,
                account_label=hint,
                actor_kind=actor_kind,
                unattended=True,
            )
        except ImportConfirmationRequiredError as e:
            self._handle_pending(
                src,
                rel_filename,
                e,
                year_month,
                result,
                account_hint=account_hint if isinstance(account_hint, str) else None,
            )
            return False
        except Exception as e:  # surfaced as structured failure entry
            self._handle_failure(
                src,
                rel_filename,
                e,
                year_month,
                result,
                logged=self._logged_attempt(source_files, logged_before),
            )
            return False
        transformable = import_result.file_type in ("ofx", "tabular")
        # An outcome the importer did not set is never reported as success.
        outcome: ImportOutcome = import_result.outcome or "needs_help"
        if outcome not in _SUCCESS_OUTCOMES:
            self._handle_no_rows(
                src, rel_filename, import_result, outcome, year_month, result
            )
            return transformable
        try:
            final = self.move_to_outcome(
                src, outcome="processed", year_month=year_month
            )
        except OSError as e:
            # File raced out from under us between import and move (external
            # mv, race with another tool). The rows landed, so the entry keeps
            # the import's outcome, and the file stays out of failed/.
            self._file_failure(
                src,
                rel_filename,
                year_month,
                result,
                error_code=self._classify_error(e)[0],
                stage="move_file",
                error_class=type(e).__name__,
                message=str(e)[:_SIDECAR_MESSAGE_MAX],
                fields={
                    **_row_fields(outcome, import_result.row_count),
                    **_created_accounts_field(import_result),
                },
                move=False,
            )
            return transformable
        result.processed.append({
            "filename": rel_filename,
            "moved_to": str(final.relative_to(self.root)),
            "transactions": import_result.transactions,
            **_row_fields(outcome, import_result.row_count),
            "file_type": import_result.file_type,
            # Inbox sync runs unattended (and may self-accept once
            # calibration opens); surface the running-balance sign-flip
            # warning so the agent / scheduler has a structured signal
            # for files that may need re-import with --sign.
            "sign_correction_suggested": import_result.sign_correction_suggested,
            # Same reason, sharper case: a saved `--sign` override just replayed,
            # so the card detector was not consulted and the amounts follow an
            # earlier human decision. The drain is the most unattended surface in
            # the product — dropping the note here would make a durable override
            # invisible exactly where nobody is watching.
            "sign_override_replayed": import_result.sign_override_replayed,
            # And the same reason again, for the account the drain just minted.
            # "Gate the merge, not the mint" lets a first-contact account through
            # without a confirm, and pays for it by requiring every surface to
            # name what it created (account-identity-resolution.md). Omitted when
            # empty so the common row stays the shape it has always been.
            **_created_accounts_field(import_result),
        })
        INBOX_SYNC_TOTAL.labels(outcome="processed").inc()
        return transformable

    def _source_outcomes(
        self, source_files: tuple[str, str]
    ) -> dict[str, tuple[ImportOutcome | None, int]] | None:
        """This file's import_log rows, or None when the log cannot be read."""
        assert self._db is not None  # noqa: S101  # sync() refuses a db-less service
        try:
            return ImportLogRepo(self._db).get_source_outcomes(source_files)
        except duckdb.Error as e:
            logger.warning(f"Could not read import log: {type(e).__name__}")
            return None

    def _logged_attempt(
        self,
        source_files: tuple[str, str],
        before: dict[str, tuple[ImportOutcome | None, int]] | None,
    ) -> tuple[ImportOutcome, int] | None:
        """(outcome, rows) of the row the last attempt on this file logged."""
        after = self._source_outcomes(source_files)
        if before is None or after is None:
            return None
        for import_id, (outcome, rows) in after.items():
            if import_id not in before and outcome is not None:
                return outcome, rows
        return None

    def _handle_no_rows(
        self,
        src: Path,
        rel_filename: str,
        import_result: ImportResult,
        outcome: ImportOutcome,
        year_month: str,
        result: InboxSyncResult,
    ) -> None:
        """File an import that returned normally but imported no transactions."""
        if import_result.file_type == "ofx" and (
            import_result.accounts or import_result.balances
        ):
            error_code = "no_transactions_balances_loaded"
            message = (
                "The accounts and balances in this file were loaded, "
                "but it contains no transactions."
            )
            suggestion = (
                "No action needed for the balances. If you expected "
                "transactions, export a period that has some."
            )
        elif import_result.details.get("transactions_extracted", 0) > 0:
            # A PDF statement read fine, and every row was already there.
            error_code = "duplicate_file"
            message = "Every transaction in this file was already imported."
            suggestion = "No action needed. 'moneybin import history' lists it."
        else:
            error_code = "no_transactions_imported"
            message = "No transactions were imported from this file."
            suggestion = "Check the file and 'moneybin import history'."
        self._file_failure(
            src,
            rel_filename,
            year_month,
            result,
            error_code=error_code,
            stage="load",
            error_class="NoTransactionsImported",
            message=message,
            suggestion=suggestion,
            fields={
                **_row_fields(outcome, import_result.row_count),
                **_created_accounts_field(import_result),
            },
        )

    def _handle_failure(
        self,
        src: Path,
        rel_filename: str,
        error: Exception,
        year_month: str,
        result: InboxSyncResult,
        *,
        logged: tuple[ImportOutcome, int] | None,
    ) -> None:
        """File an import that raised; ``logged`` is its import_log row, if any."""
        error_code, stage = self._classify_error(error)
        outcome: ImportOutcome = (
            "unsupported" if error_code in _UNSUPPORTED_CODES else "needs_help"
        )
        row_count = 0
        if logged is not None:
            outcome, row_count = logged
        self._file_failure(
            src,
            rel_filename,
            year_month,
            result,
            error_code=error_code,
            stage=stage,
            error_class=type(error).__name__,
            message=str(error)[:_SIDECAR_MESSAGE_MAX],
            suggestion=self._suggestion_for(error_code, error),
            extra=(
                {"route_reason": error.reason}
                if isinstance(error, PDFNeedsExtractionError)
                else None
            ),
            fields=_row_fields(outcome, row_count),
        )

    def _file_failure(
        self,
        src: Path,
        rel_filename: str,
        year_month: str,
        result: InboxSyncResult,
        *,
        error_code: str,
        stage: str,
        error_class: str,
        message: str,
        fields: dict[str, object],
        suggestion: str | None = None,
        extra: dict[str, object] | None = None,
        move: bool = True,
    ) -> None:
        """Move the file to failed/, write its sidecar and record the entry."""
        # The bare name: rel_filename can carry the user's account folder.
        log_line = f"Inbox import failed: {src.name} → {error_code} ({error_class})"

        def _base_entry() -> dict[str, object]:
            entry: dict[str, object] = {
                "filename": rel_filename,
                "error_code": error_code,
                "stage": stage,
                "error_class": error_class,
                "message": message,
                **(extra or {}),
                **fields,
            }
            if suggestion is not None:
                entry["suggestion"] = suggestion
            return entry

        if not move or not src.exists():
            # File vanished between enumerate() and import — nothing to move.
            # Record the failure but continue draining remaining files.
            result.failed.append(_base_entry())
            INBOX_SYNC_TOTAL.labels(outcome="failed").inc()
            logger.warning(log_line)
            return
        try:
            moved = self.move_to_outcome(src, outcome="failed", year_month=year_month)
        except OSError as move_err:
            # Disk full, cross-device, permission, etc. Don't let a failed
            # move-to-failed/ abort the whole drain — record what we know and
            # continue to the next file.
            result.failed.append(_base_entry())
            INBOX_SYNC_TOTAL.labels(outcome="failed").inc()
            logger.warning(
                f"{log_line} (could not move to failed/: {move_err.__class__.__name__})"
            )
            return
        sidecar = self.write_error_sidecar(
            moved,
            error_code=error_code,
            stage=stage,
            message=message,
            suggestion=suggestion,
            extra=extra,
        )
        entry = _base_entry()
        entry["moved_to"] = str(moved.relative_to(self.root))
        entry["sidecar"] = str(sidecar.relative_to(self.root))
        result.failed.append(entry)
        INBOX_SYNC_TOTAL.labels(outcome="failed").inc()
        logger.warning(log_line)

    def _handle_pending(
        self,
        src: Path,
        rel_filename: str,
        error: Exception,
        year_month: str,
        result: InboxSyncResult,
        *,
        account_hint: str | None = None,
    ) -> None:
        """Move surfaced file to pending/ and write a proposal sidecar.

        Reached when ``ImportService.import_file`` raises
        ``ImportConfirmationRequiredError``: the detector formed a proposal
        (or surfaced a low-tier no-proposal state) and the user must
        confirm before data lands. The file lands in ``pending/YYYY-MM/``
        next to a YAML sidecar carrying the proposed mapping, tier,
        score, flagged fields, missing required, and concrete
        ``moneybin import confirm`` invocations the user can run to
        ratify or override.
        """
        from moneybin.services.import_confirmation import (
            ImportConfirmationRequiredError,
            ProposedMapping,
            SignConventionProposal,
        )

        if not isinstance(error, ImportConfirmationRequiredError):
            # Caller is the only invocation site and always passes the right
            # type; this branch is defensive against future refactors.
            raise TypeError(
                "_handle_pending requires an ImportConfirmationRequiredError"
            )
        outcome_obj = error.outcome
        log_line = (
            f"Inbox import requires confirmation: {src.name} "
            f"→ tier={outcome_obj.confidence.tier} reason={outcome_obj.reason}"
        )

        def _base_entry() -> dict[str, object]:
            return {
                "filename": rel_filename,
                "channel": outcome_obj.channel,
                "tier": outcome_obj.confidence.tier,
                "score": outcome_obj.confidence.score,
                "reason": outcome_obj.reason,
                **_row_fields("needs_decision", 0),
            }

        if not src.exists():
            result.pending.append(_base_entry())
            INBOX_SYNC_TOTAL.labels(outcome="pending").inc()
            logger.info(log_line)
            return
        try:
            moved = self.move_to_outcome(src, outcome="pending", year_month=year_month)
        except OSError as move_err:
            result.pending.append(_base_entry())
            INBOX_SYNC_TOTAL.labels(outcome="pending").inc()
            logger.warning(
                f"{log_line} (could not move to pending/: "
                f"{move_err.__class__.__name__})"
            )
            return

        proposed_mapping: dict[str, str] = {}
        unmapped_columns: list[str] = []
        # A sign-convention gate carries no column mapping — it proposes inverting
        # every amount's sign. Carry the matched-disclosure evidence and the
        # printed-vs-recorded rows into the sidecar so the "magic" (a whole-ledger
        # flip) stays visible to whoever ratifies it. See write_pending_sidecar.
        sign_convention: str | None = None
        sign_prior_convention: str | None = None
        sign_evidence: list[str] = []
        sign_sample_rows: list[dict[str, str]] = []
        sign_row_counts: tuple[int | None, int | None] = (None, None)
        if isinstance(outcome_obj.proposed, ProposedMapping):
            proposed_mapping = dict(outcome_obj.proposed.field_mapping)
            unmapped_columns = list(outcome_obj.proposed.unmapped_columns)
        elif isinstance(outcome_obj.proposed, SignConventionProposal):
            sign_convention = outcome_obj.proposed.sign_convention
            sign_prior_convention = outcome_obj.proposed.prior_sign_convention
            sign_evidence = list(outcome_obj.proposed.evidence)
            sign_sample_rows = [dict(r) for r in outcome_obj.proposed.sample_rows]
            sign_row_counts = (
                outcome_obj.proposed.positive_row_count,
                outcome_obj.proposed.negative_row_count,
            )

        # move_to_outcome may have appended a collision suffix, changing the stem
        # after the proposal's bare content-key was built from the original name.
        # Repoint it so the sidecar's --account-binding command matches the key
        # `import confirm <moved>` will recompute.
        pending_proposals = list(outcome_obj.account_proposals)
        rekey_bare_proposals_for_path(pending_proposals, moved)

        # Computed once, used for BOTH the persisted sidecar and the transient
        # live-drain entry below — the same allowlisted projection
        # (date/amount/description only, never raw rows) that the sidecar's
        # `samples` field already carries, so there is no remaining reason to
        # keep it out of the durable record `import confirm --accept` reads
        # days later with nothing else to show for it.
        disputed_fields: list[dict[str, str]] = []
        if outcome_obj.header_position_ambiguous_rows:
            from moneybin.services.import_confirmation import disputed_row_fields

            disputed_fields = disputed_row_fields(
                outcome_obj.header_position_ambiguous_rows,
                outcome_obj.header_position_ambiguous_header_cells,
                proposed_mapping,
            )

        sidecar = self.write_pending_sidecar(
            moved,
            channel=outcome_obj.channel,
            tier=outcome_obj.confidence.tier,
            score=outcome_obj.confidence.score,
            reason=outcome_obj.reason,
            proposed_mapping=proposed_mapping,
            samples=outcome_obj.samples,
            flagged=list(outcome_obj.confidence.flagged),
            missing_required=list(outcome_obj.confidence.missing_required),
            unmapped_columns=unmapped_columns,
            account_option=self._account_option(account_hint),
            account_proposals=pending_proposals,
            sign_convention=sign_convention,
            sign_prior_convention=sign_prior_convention,
            sign_evidence=sign_evidence,
            sign_sample_rows=sign_sample_rows,
            sign_positive_row_count=sign_row_counts[0],
            sign_negative_row_count=sign_row_counts[1],
            error_message=outcome_obj.error_message,
            header_position_ambiguous_rows=disputed_fields,
        )
        entry = _base_entry()
        entry["moved_to"] = str(moved.relative_to(self.root))
        entry["sidecar"] = str(sidecar.relative_to(self.root))
        # Carry the (rekeyed) proposals in the envelope, not only the on-disk
        # sidecar: a REST/MCP client can't read the sidecar, and a CLI/JSON
        # consumer shouldn't have to. Same list the sidecar persists.
        entry["account_proposals"] = pending_proposals
        # The channel decides which recoveries are real for this row — the
        # inbox subfolder move answers an account gate on tabular only. Without
        # it every surface rendering these entries has to re-derive the file
        # type from a name, and would get a .pdf holding OFX text wrong.
        entry["channel"] = outcome_obj.channel
        # The live drain summary AND the persisted sidecar now carry the same
        # allowlisted projection (date/amount/description cells only, via the
        # PROPOSED mapping — the only one that exists at this first-contact
        # point) so import_inbox.py's text/JSON renderers, and a later
        # `import confirm --accept` reading the sidecar days after an
        # unattended sync, both have the evidence to show.
        if disputed_fields:
            entry["header_position_ambiguous_rows"] = disputed_fields
        result.pending.append(entry)
        INBOX_SYNC_TOTAL.labels(outcome="pending").inc()
        logger.info(log_line)

    @staticmethod
    def _classify_error(error: Exception) -> tuple[str, str]:
        """Map an exception to (error_code, stage)."""
        # The PDF errors first: no generic branch below may claim them.
        if isinstance(error, PDFNeedsExtractionError):
            return ("needs_extraction", "extract")
        if isinstance(error, PDFNoTablesError):
            return (error.code, "extract")
        if (
            isinstance(error, UserError)
            and error.code == error_codes.IMPORT_PDF_NO_TEXT_LAYER
        ):
            return (error.code, "extract")
        if isinstance(error, FileNotFoundError):
            return ("file_not_found", "open_file")
        if isinstance(error, PermissionError):
            return ("permission_error", "open_file")
        if isinstance(error, ValueError):
            msg = str(error)
            for needle, code, stage in _VALUE_ERROR_PATTERNS:
                if needle in msg:
                    return (code, stage)
            return ("value_error", "import")
        # DuckDB binder/catalog errors signal a stale schema (e.g. table
        # missing a column the loader expects). Almost always means a
        # migration hasn't been applied to this DB; the suggestion below
        # tells the operator how to fix it.
        if isinstance(error, duckdb.BinderException | duckdb.CatalogException):
            return ("schema_mismatch", "load")
        return ("import_error", "import")

    @staticmethod
    def _suggestion_for(error_code: str, error: Exception) -> str | None:
        """User-facing hint for known error codes.

        Permission and PDF failures are the codes whose fix depends on the
        exception, not just the code. A mode denial (EACCES) clears with
        chmod/chown, while a macOS privacy denial (EPERM under a protected
        root) never does. Delegating to ``permission_advice`` keeps the sidecar
        from confidently prescribing chmod for a denial chmod cannot fix.

        ``error`` is required, not defaulted: a caller that omitted it would
        silently get no permission suggestion at all rather than a wrong one,
        and that regression would be invisible in the sidecar.
        """
        if isinstance(error, PDFNeedsExtractionError | PDFNoTablesError):
            # The error knows whether AI help could read this file.
            return error.hint
        if isinstance(error, UserError) and error.hint:
            return error.hint
        if error_code == "permission_error" and isinstance(error, PermissionError):
            # None, not cwd: cwd is not the path that failed, and guessing from
            # it could aim Full-Disk-Access advice at an unrelated EPERM.
            target = Path(error.filename) if error.filename else None
            hint, _ = permission_advice(error.errno or 0, platform.system(), target)
            return hint
        return {
            "unsupported_file_type": (
                "Convert to OFX/QFX, CSV, TSV, XLSX, Parquet, or PDF."
            ),
            "empty_file": "File contained no data rows; remove or replace.",
            "schema_mismatch": (
                "Database schema is out of date. Run "
                "'moneybin db migrate' to apply pending migrations, then "
                "re-run sync."
            ),
        }.get(error_code)

    @staticmethod
    def write_error_sidecar(
        moved_path: Path,
        *,
        error_code: str,
        stage: str,
        message: str,
        suggestion: str | None = None,
        extra: dict[str, object] | None = None,
    ) -> Path:
        """Write a <filename>.error.yml sidecar next to a failed file."""
        sidecar = moved_path.with_name(moved_path.name + ".error.yml")
        payload: dict[str, object] = {
            "error_code": error_code,
            "stage": stage,
            "message": message,
        }
        if suggestion is not None:
            payload["suggestion"] = suggestion
        if extra:
            payload.update(extra)
        sidecar.write_text(yaml.safe_dump(payload, sort_keys=False))
        sidecar.chmod(_FILE_MODE)
        return sidecar

    def _account_option(self, hint: str | None) -> str | None:
        """The ``import confirm`` option that says what the inbox folder says."""
        if hint is None:
            return None
        exists = self._db is not None and AccountNamesRepo(self._db).find(
            account_handle(hint)
        )
        return f"--account {hint}" if exists else f"--new-account {hint}"

    @staticmethod
    def write_pending_sidecar(
        moved_path: Path,
        *,
        channel: str,
        tier: str,
        score: float,
        reason: str,
        proposed_mapping: dict[str, str],
        samples: dict[str, list[str]],
        flagged: list[str],
        missing_required: list[str],
        unmapped_columns: list[str],
        account_option: str | None = None,
        account_proposals: list[AccountProposalDict] | None = None,
        sign_convention: str | None = None,
        sign_prior_convention: str | None = None,
        sign_evidence: list[str] | None = None,
        sign_sample_rows: list[dict[str, str]] | None = None,
        sign_positive_row_count: int | None = None,
        sign_negative_row_count: int | None = None,
        error_message: str = "",
        header_position_ambiguous_rows: list[dict[str, str]] | None = None,
    ) -> Path:
        """Write a <filename>.pending.yml sidecar with the detector proposal.

        The sidecar carries enough context for a human (or agent) to run
        ``moneybin import confirm <pending-path>`` with `--accept` or
        `--mapping field=column` to ratify or override the detector's
        proposal. Sample values are bounded by the upstream
        ``_SAMPLE_SIZE`` cap; no extra truncation is applied here.

        ``header_position_ambiguous_rows`` is the already-allowlisted
        projection (``disputed_row_fields`` output — date/amount/description
        cells only, NEVER raw rows) for ``reason="header_position_ambiguous"``.
        Defaults to ``None``/empty for every other reason. A reader (e.g.
        ``import confirm``) that finds no such key at all — an old sidecar
        written before this field existed — treats a missing key the same as
        an empty list: no evidence to show, exactly as before this change.

        ``account_option`` (the inbox subdirectory as a command-line option,
        e.g. ``--new-account joint-checking``) is appended to the action lines
        so a single-account CSV that arrived via ``inbox/<account>/`` confirms
        cleanly when the user runs the suggested command verbatim. Without
        it, a single-account CSV with no subfolder hint elicits an
        ``account_confirmation`` — the hint supplies the identity directly.

        ``account_proposals`` is passed for ``reason="account_confirmation"``
        so the sidecar can name the real source key in the --account-binding
        hint. For other reasons it is not used to build actions and serializes as an empty list in the payload.

        ``reason="sign_convention"`` (a card statement proposing to invert every
        amount) is special-cased: the mapping/``--accept`` language does not
        apply — there is no column mapping, and ``--accept`` would silently flip
        the whole ledger. The sidecar instead names the honest recovery
        (``import files <path> --confirm`` if it IS a card / ``--sign
        negative_is_expense`` if it is NOT) and carries the matched-disclosure
        evidence (``sign_evidence``) plus the printed-vs-recorded rows
        (``sign_sample_rows``, with the statement's per-polarity row counts) so
        the flip is visible before anyone ratifies it.
        Mirrors the MCP ``_sign_confirm_actions`` treatment.
        """
        from moneybin.privacy.payloads.imports import (
            ImportConfirmationAccountProposal,
        )
        from moneybin.privacy.redaction import redact_typed
        from moneybin.services.import_confirmation import (
            header_position_ambiguous_recovery_sidecar,
            header_row_consumed_recovery,
            unreadable_date_recovery,
        )

        # Every suggested command interpolates this path; a pending file under
        # "Bank Exports/" otherwise emits a command the reader cannot paste.
        quoted_path = shlex.quote(str(moved_path))
        sidecar = moved_path.with_name(moved_path.name + ".pending.yml")
        if reason == "sign_convention":
            # "magic stays visible": a whole-ledger sign inversion the user can't
            # see the evidence for must never be applied. Show the disclosures +
            # the printed-vs-recorded rows, and offer the two honest recoveries —
            # never the tabular --accept/--mapping hints (--accept would flip
            # silently; --mapping is a dead-end loop for a PDF).
            payload: dict[str, object] = {
                "channel": channel,
                "tier": tier,
                "score": round(float(score), 4),
                "reason": reason,
                "error_message": error_message,
                "sign_convention": sign_convention,
                "sign_prior_convention": sign_prior_convention,
                "sign_evidence": list(sign_evidence or []),
                "sign_sample_rows": [dict(r) for r in (sign_sample_rows or [])],
                "sign_positive_row_count": sign_positive_row_count,
                "sign_negative_row_count": sign_negative_row_count,
                "actions": _sign_sidecar_actions(
                    moved_path,
                    proposed_sign=sign_convention,
                    prior_sign=sign_prior_convention,
                ),
            }
            sidecar.write_text(yaml.safe_dump(payload, sort_keys=False))
            sidecar.chmod(_FILE_MODE)
            return sidecar
        proposals = account_proposals or []
        actions: list[str] = []
        if reason == "account_confirmation":
            # The column layout is settled; only the account identity is open.
            # --accept ratifies the settled mapping (the confirm guard requires
            # --accept or --mapping); the account answer rides alongside it as
            # --account-binding/--new-account. We don't offer a standalone
            # --accept/--mapping action (an --accept with no binding loops back
            # to the account gate). Also offer the inbox/<account-slug>/ path.
            # Keyed by proposal_ref, never by source_account_key: on OFX that
            # key is the institution's <ACCTID>, and this command is written
            # into a sidecar that outlives the session. Every other surface
            # emitting this command already binds by ref; this was the last one
            # keying it by the raw value.
            keys = [str(p.get("proposal_ref", "")) for p in proposals] or [
                "<proposal_ref>"
            ]
            # One command must carry a binding for every proposal — the gate is
            # all-or-nothing, so supplying only some keys re-prompts and persists
            # nothing. Emit a single command listing all bindings.
            bindings = " ".join(
                f"--account-binding {key}=<account|new>" for key in keys
            )
            # Each suggested name, ready to edit; ignored for an adopted account.
            names = "".join(
                " --account-meta "
                + shlex.quote(f"{p['proposal_ref']}:account_name={p['suggested_name']}")
                for p in proposals
                if p.get("suggested_name")
            )
            actions.append(
                f"moneybin import confirm {quoted_path} --accept {bindings}{names} "
                "(adopt existing accounts, or 'new' to mint distinct ones; "
                "supply every proposal ref in this one command)"
            )
            # Both remaining recoveries answer the gate with a *name*, so both
            # ask the one channel table whether this channel would honor one.
            # Naming an account directly is refused outright off tabular
            # (IMPORT_ACCOUNT_SIGNAL_UNSUPPORTED), and `_sync_one` drops the
            # folder hint there too — either one printed here reads as a fix and
            # costs a full drain cycle to disprove. A PDF is single-account by
            # construction, so `len(keys) == 1` holds for essentially every PDF
            # account gate: without the channel check this was the *usual*
            # printed recovery, not an edge case.
            if channel_honors_new_account(channel):
                if len(keys) == 1:
                    actions.append(
                        f"moneybin import confirm {quoted_path} --accept "
                        "--new-account <name> (name a new account directly)"
                    )
                actions.append(
                    "Or move the file into inbox/<account-slug>/ and re-run sync "
                    "(the subfolder names the account)."
                )
        elif reason == "header_row_consumed":
            # No --accept, --mapping or --date-format recovers a consumed
            # header row; inbox sync never names a format, so only the
            # shared classifier reaches this branch. The one recovery it
            # prints runs `import files` or `import formats delete` — like
            # the unreadable_date --date-format half below, neither calls
            # archive_confirmed_file, so the file and this sidecar stay in
            # pending/ and the next sync re-processes a finished item.
            actions.append(
                header_row_consumed_recovery(str(moved_path), format_name=None)
            )
            actions.append(
                "That recovery does not archive — delete this sidecar and "
                f"move {moved_path.name} out of pending/ afterwards, or the "
                "next sync will process it again."
            )
        elif reason == "header_position_ambiguous":
            # Unlike header_row_consumed, --accept genuinely resolves this —
            # it ratifies the detected header position, nothing was consumed.
            # header_position_ambiguous_recovery_sidecar (not the general
            # CLI/MCP variant, which names `import files --confirm` too —
            # see that function's own docstring for why that command is
            # wrong in this lifecycle) is the one recovery string for this
            # context, shared with import_inbox.py's drain summary.
            actions.append(header_position_ambiguous_recovery_sidecar(str(moved_path)))
        elif reason == "unreadable_date":
            # Two halves, and only one stays inside the inbox lifecycle. A
            # wrong-column correction runs through `import confirm`, which
            # archives on success. An unrecognized format needs --date-format,
            # which only `import files` carries — and that command does not
            # call archive_confirmed_file, so the file and this sidecar stay
            # in pending/ and the next sync re-processes a finished item. Say
            # so rather than leaving the user to discover it.
            actions.append(
                f"moneybin import confirm {quoted_path} "
                "--mapping transaction_date=<source_column> (if a status "
                "column claimed the date alias — this path archives the file "
                "on success)"
            )
            actions.append(unreadable_date_recovery(str(moved_path)))
            actions.append(
                "If you recover via `import files --date-format`, delete this "
                f"sidecar and move {moved_path.name} out of pending/ "
                "afterwards — that command does not archive, so the next sync "
                "would process it again."
            )
        else:
            account_suffix = f" {account_option}" if account_option else ""
            # resolve_or_confirm refuses --accept on low-tier proposals; omit the
            # accept hint there so the user (or agent) doesn't loop back with the
            # same outcome. Override is always available as a recovery path.
            if tier != "low":
                actions.append(
                    f"moneybin import confirm {quoted_path} --accept{account_suffix} "
                    "(accept the proposed mapping as-is)"
                )
            actions.append(
                f"moneybin import confirm {quoted_path} "
                f"--mapping <dest_field>=<source_column>{account_suffix} "
                "(partial-merge override; repeatable)"
            )
        payload = {
            "channel": channel,
            "tier": tier,
            "score": round(float(score), 4),
            "reason": reason,
            "proposed_mapping": dict(proposed_mapping),
            "samples": {k: list(v) for k, v in samples.items()},
            # Already-allowlisted (disputed_row_fields output — never raw
            # rows), same data class as `samples` above. Populated only for
            # reason="header_position_ambiguous"; empty for every other
            # reason. See this method's docstring for the old-sidecar default.
            "header_position_ambiguous_rows": [
                dict(r) for r in (header_position_ambiguous_rows or [])
            ],
            "flagged": list(flagged),
            "missing_required": list(missing_required),
            "unmapped_columns": list(unmapped_columns),
            # Masked by the same declaration every other surface uses. A
            # sidecar is the one artifact here that outlives the session, which
            # `.claude/rules/security.md` names as a boundary that matters in
            # its own right — so it is the last place a raw <ACCTID> should
            # persist, not the one place exempt because the statement sits
            # beside it.
            "account_proposals": [
                redact_typed(
                    p, consent=None, declared_type=ImportConfirmationAccountProposal
                )
                for p in proposals
            ],
            "actions": actions,
        }
        sidecar.write_text(yaml.safe_dump(payload, sort_keys=False))
        sidecar.chmod(_FILE_MODE)
        return sidecar
