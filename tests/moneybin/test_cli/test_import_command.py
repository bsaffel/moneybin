"""Tests for the `moneybin import files` CLI command."""

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from typer.core import TyperGroup
from typer.main import get_command
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols
from moneybin.repositories.import_log_repo import ImportHistoryPage
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    BatchImportResult,
    ImportRefreshError,
    ImportResult,
)

runner = CliRunner()


@contextmanager
def _fake_db_ctx(*_args: object, **_kwargs: object) -> Generator[object, None, None]:
    """Stands in for both ``handle_cli_errors`` and ``get_database``.

    Accepts any argument because it replaces two functions with different
    signatures — ``handle_cli_errors(payload_type=...)`` and
    ``get_database(read_only=...)``. Matches the doubles in
    ``test_cli_import_inbox.py`` and ``test_transactions_list.py``, which had
    already widened for the same reason.
    """
    db = MagicMock()
    db.execute.return_value.fetchall.return_value = []  # an empty import log
    yield db


@pytest.fixture()
def csv_path(tmp_path: Path) -> Path:
    """Tiny single-row CSV fixture for CLI smoke tests."""
    p = tmp_path / "x.csv"
    p.write_text("Date,Amount,Description\n2025-01-01,1.00,X\n")
    return p


def test_yes_help_says_it_stops_questions_and_accepts_nothing() -> None:
    command = get_command(app)
    assert isinstance(command, TyperGroup)
    [yes] = [
        param for param in command.commands["files"].params if "--yes" in param.opts
    ]

    assert getattr(yes, "help", None) == (
        "Do not ask questions; anything that needs an answer stops the import"
    )


@pytest.mark.parametrize(("flags", "asks"), [([], True), (["--yes"], False)])
@pytest.mark.parametrize("files", [1, 2])
def test_yes_stops_the_service_from_asking_on_a_terminal(
    csv_path: Path, flags: list[str], asks: bool, files: int
) -> None:
    other = csv_path.with_name("y.csv")
    other.write_bytes(csv_path.read_bytes())
    paths = [str(csv_path), str(other)][:files]
    service = "moneybin.services.import_service.ImportService"
    batch = BatchImportResult(
        per_file=[], transforms_applied=False, transforms_duration_seconds=None
    )
    one = ImportResult(outcome="imported", file_path=str(csv_path), file_type="tabular")
    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(f"{service}.import_file", return_value=one) as single,
        patch(f"{service}.import_files", return_value=batch) as several,
        patch("moneybin.cli.commands.import_cmd.sys") as fake_sys,
    ):
        fake_sys.stdin.isatty.return_value = True
        result = runner.invoke(app, ["files", *paths, *flags])

    assert result.exit_code == 0, result.output
    used = single if files == 1 else several
    used.assert_called_once()
    assert used.call_args.kwargs["interactive"] is asks


def test_yes_applies_to_several_files_without_a_warning(csv_path: Path) -> None:
    other = csv_path.with_name("y.csv")
    other.write_bytes(csv_path.read_bytes())
    batch = BatchImportResult(
        per_file=[], transforms_applied=False, transforms_duration_seconds=None
    )
    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=batch,
        ),
        patch("moneybin.cli.commands.import_cmd.logger") as log,
    ):
        result = runner.invoke(app, ["files", str(csv_path), str(other), "--yes"])

    assert result.exit_code == 0, result.output
    assert "Per-file flags" not in str(log.warning.call_args_list)


def test_import_file_surfaces_sign_correction_warning(csv_path: Path) -> None:
    """When ImportResult.sign_correction_suggested=True, a warning goes to stderr."""

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            sign_correction_suggested=True,
        )

    with (
        patch(
            "moneybin.cli.utils.handle_cli_errors",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.database.get_database",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        result = runner.invoke(
            app,
            ["files", str(csv_path), "--new-account", "Test"],
            catch_exceptions=False,
        )

    assert result.exit_code == 0, result.output
    # typer.echo(..., err=True) goes to stderr; CliRunner mixes it into output
    assert "Sign convention may be inverted" in result.output


def test_import_files_single_no_knobs_surfaces_sign_correction_warning(
    csv_path: Path,
) -> None:
    """Single-file import (no per-file knobs) emits the sign-inversion warning.

    Single-path invocations always route through import_file (not import_files)
    so ImportConfirmationRequiredError can bubble.  The sign-correction warning
    still surfaces through this path.
    """

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            sign_correction_suggested=True,
        )

    with (
        patch(
            "moneybin.cli.utils.handle_cli_errors",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.database.get_database",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        result = runner.invoke(
            app,
            ["files", str(csv_path)],
            catch_exceptions=False,
        )

    assert result.exit_code == 0, result.output
    assert "Sign convention may be inverted" in result.output


def test_import_files_single_surfaces_the_retirement_its_refresh_caused(
    csv_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A single-file import names transfers its own refresh reversed.

    The single-file invocation routes through ``import_file``, whose refresh
    runs the same match step the batch path does. ``_single_file_success`` has
    to carry the count onto the batch it synthesizes, or the shared warning
    below it can never fire for the most common way to run this command.
    """

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            core_tables_rebuilt=True,
            transfers_retired=2,
        )

    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        with caplog.at_level("WARNING"):
            result = runner.invoke(
                app, ["files", str(csv_path)], catch_exceptions=False
            )

    assert result.exit_code == 0, result.output
    # The helper reports through the project logger, which targets stderr.
    assert "Retired 2 previously accepted transfer(s)" in caplog.text
    assert "moneybin system audit undo" in caplog.text


def test_import_files_reports_the_best_effort_steps_its_refresh_ran(
    csv_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """An import runs four best-effort steps and reported none of them.

    ``import_file``'s refresh runs a matcher, a categorizer, an identity pass
    and a network-touching rate backfill. ``transforms_error`` covers only the
    SQLMesh apply, so a provider outage mid-import read as a clean import — and
    each of these outcomes carries a remedy the others do not.
    """
    from moneybin.services.refresh_outcome import RefreshStepOutcome, StageOutcome

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            core_tables_rebuilt=True,
            refresh_steps=RefreshStepOutcome(
                stages=(
                    StageOutcome(
                        step="categorize", ran=True, error="categorizer blew up"
                    ),
                ),
                rate_pairs_unsupported=("EUR/XTS",),
            ),
        )

    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        with caplog.at_level("WARNING"):
            result = runner.invoke(
                app, ["files", str(csv_path)], catch_exceptions=False
            )

    assert result.exit_code == 0, result.output
    assert "Categorization step failed" in caplog.text
    assert "EUR/XTS" in caplog.text
    assert "moneybin fx set" in caplog.text


def test_import_files_retirement_warning_survives_quiet(
    csv_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """``-q`` drops informational output; it must not drop this.

    ``moneybin refresh``, ``moneybin sync pull``, and the inbox drain all emit
    this warning regardless of ``--quiet`` — the reversal is a decision the
    *user* made being undone, not a status line. Leaving ``import files`` as
    the one surface that swallows it would be the second pattern for one job.
    """

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            core_tables_rebuilt=True,
            transfers_retired=3,
        )

    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        with caplog.at_level("INFO"):
            result = runner.invoke(
                app, ["files", str(csv_path), "--quiet"], catch_exceptions=False
            )

    assert result.exit_code == 0, result.output
    assert "Retired 3 previously accepted transfer(s)" in caplog.text
    # -q still suppresses the per-file status line it is meant to suppress.
    assert "✅" not in caplog.text


def test_import_files_reports_a_retirement_its_failed_refresh_committed(
    csv_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """A failed transform must not swallow a reversal the match step committed.

    The refresh reconciles inside its *match* step and commits there, so a
    transform apply that dies afterwards leaves the reversal on disk. Neither
    of the two paths that report it can see this one: the raise discards
    ``ImportResult``, and the exception escapes past the success-path warning
    entirely rather than landing in ``_single_file_failure`` (which catches
    only ``ValueError``/``PermissionError``). So the count rides on the
    exception, the way ``MatchRunError`` carries a partial run.
    """

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        raise ImportRefreshError(
            "SQLMesh transforms failed: apply reported no plan",
            transfers_retired=2,
        )

    with (
        patch("moneybin.cli.utils.handle_cli_errors", _fake_db_ctx),
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        with caplog.at_level("WARNING"):
            result = runner.invoke(app, ["files", str(csv_path)])

    # The failure still fails: this discloses the reversal, it does not absolve
    # the transform.
    assert result.exit_code != 0
    assert "Retired 2 previously accepted transfer(s)" in caplog.text
    assert "moneybin system audit undo" in caplog.text


def test_import_file_surfaces_ratified_sign_replay_note(csv_path: Path) -> None:
    """A replayed `--sign` override must be visible, not silent.

    The override disarms the card-marker guard for this format on every future
    statement. That is a durable decision acting without re-asking, so the import
    says so — the user's condition for having a durable override at all.
    """

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="pdf",
            sign_override_replayed=True,
        )

    with (
        patch(
            "moneybin.cli.utils.handle_cli_errors",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.database.get_database",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        result = runner.invoke(app, ["files", str(csv_path)], catch_exceptions=False)

    assert result.exit_code == 0, result.output
    assert "saved --sign override" in result.output


def test_import_file_no_sign_warning_when_not_suggested(csv_path: Path) -> None:
    """When sign_correction_suggested=False, no warning is printed."""

    def fake_run_import(
        path: Path, request: ImportRequest, **_kwargs: Any
    ) -> ImportResult:
        return ImportResult(
            outcome="imported",
            file_path=str(path),
            file_type="tabular",
            sign_correction_suggested=False,
        )

    with (
        patch(
            "moneybin.cli.utils.handle_cli_errors",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.database.get_database",
            _fake_db_ctx,
        ),
        patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=fake_run_import,
        ),
    ):
        result = runner.invoke(
            app,
            ["files", str(csv_path), "--new-account", "Test"],
            catch_exceptions=False,
        )

    assert result.exit_code == 0, result.output
    assert "Sign convention" not in result.output


_HISTORY_RECORDS = [
    {
        "import_id": "imp_0123456789ab",
        "status": "completed",
        "rows_imported": 1204,
        "rows_rejected": 0,
        "source_file": "/data/statements/january.csv",
    },
    {
        "import_id": "imp_ba9876543210",
        "status": "failed",
        "rows_imported": 0,
        "rows_rejected": 17,
        "source_file": "/data/statements/february.csv",
    },
]


def _history_page(records: list[dict[str, Any]]) -> ImportHistoryPage:
    return ImportHistoryPage(
        records=records,
        total_count=57,
        snapshot_started_at=None,
        snapshot_import_id=None,
        has_more=True,
    )


def _patched_history() -> Any:
    return patch(
        "moneybin.services.import_service.ImportService.get_import_history_page",
        return_value=_history_page(_HISTORY_RECORDS),
    )


def _pager_policy(*, no_pager: bool = False) -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=not no_pager,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=80,
        height=3,
        symbols=TerminalSymbols(success="OK", attention="!", failure="X", action=">"),
        minus="-",
    )


def test_import_history_renders_a_table_not_a_padded_rule(
    wide_terminal: None,
) -> None:
    """Requirement 1: the roll drew its own header and a 100-character rule.

    The rule was a fixed width regardless of the terminal or the values, so a
    long source path ran past it and a short one left it dangling.
    """
    with patch("moneybin.database.get_database", _fake_db_ctx), _patched_history():
        result = runner.invoke(app, ["history", "--wide"], catch_exceptions=False)

    assert result.exit_code == 0, result.output
    assert "┃" in result.stdout
    assert "-" * 100 not in result.stdout
    for header in ("import", "status", "imported", "rejected", "source file"):
        assert header in result.stdout
    # The whole path, which is what tells two same-named imports apart.
    assert "/data/statements/january.csv" in result.stdout


def test_import_history_distinguishes_same_named_files(wide_terminal: None) -> None:
    """The same file name under two directories is two imports, not one.

    `source_file` is part of `raw.tabular_transactions`' dedup key, so the same
    content read from a different path is a different import. The column exists
    to answer which one, and a basename cannot.
    """
    records = [
        dict(_HISTORY_RECORDS[0], source_file="/checking/january.csv"),
        dict(_HISTORY_RECORDS[1], source_file="/savings/january.csv"),
    ]
    with (
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.get_import_history_page",
            return_value=_history_page(records),
        ),
    ):
        result = runner.invoke(app, ["history", "--wide"], catch_exceptions=False)

    assert result.exit_code == 0, result.output
    assert "/checking/january.csv" in result.stdout
    assert "/savings/january.csv" in result.stdout


def test_import_history_renders_one_row_per_import(wide_terminal: None) -> None:
    """Requirement 35: two imports are two rows, whatever they have in common."""
    with patch("moneybin.database.get_database", _fake_db_ctx), _patched_history():
        result = runner.invoke(app, ["history"], catch_exceptions=False)

    assert result.exit_code == 0, result.output
    assert "imp_0123456789ab" in result.stdout
    assert "imp_ba9876543210" in result.stdout
    # A row count is grouped by thousands like every other number, but it is
    # not an amount: `1,204.00` would mean a count had been routed through
    # `format_money`.
    assert "1,204" in result.stdout
    assert "1,204.00" not in result.stdout


def test_import_history_no_pager_prints_the_complete_finite_answer(
    wide_terminal: None,
) -> None:
    """A caller can opt out of paging without losing a full action target."""
    with patch("moneybin.database.get_database", _fake_db_ctx), _patched_history():
        result = runner.invoke(app, ["history", "--no-pager"], catch_exceptions=False)

    assert result.exit_code == 0, result.output
    assert "imp_0123456789ab" in result.stdout
    assert "imp_ba9876543210" in result.stdout
    assert "Use 'moneybin import revert <import_id>'" in result.stdout


def test_import_history_pager_and_no_pager_receive_the_same_complete_answer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The long catalog passes its complete rendered answer to the pager once."""
    records = [
        dict(record, import_id=f"{record['import_id']}-{index}")
        for index in range(4)
        for record in _HISTORY_RECORDS
    ]
    captured: list[str] = []
    monkeypatch.setattr(
        "moneybin.cli.commands.import_cmd.get_terminal_policy", _pager_policy
    )

    def capture_page(text: str, *, color: bool, wide: bool) -> bool:
        captured.append(text)
        return True

    monkeypatch.setattr("moneybin.cli.pager.page_text", capture_page)
    with (
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.get_import_history_page",
            return_value=_history_page(records),
        ),
    ):
        paged = runner.invoke(app, ["history", "--limit", "8"])
        direct = runner.invoke(app, ["history", "--limit", "8", "--no-pager"])

    assert paged.exit_code == direct.exit_code == 0
    assert len(captured) == 1
    assert "Latest 8 of 57 import(s)" in captured[0]
    assert captured[0].removesuffix("\nq return to shell\n") == direct.stdout


def test_import_history_empty_filter_names_the_scope_and_recovery(
    wide_terminal: None,
) -> None:
    """A filtered empty history tells the reader which exact lookup missed."""
    with (
        patch("moneybin.database.get_database", _fake_db_ctx),
        patch(
            "moneybin.services.import_service.ImportService.get_import_history",
            return_value=[],
        ),
    ):
        result = runner.invoke(
            app, ["history", "--import-id", "imp_missing"], catch_exceptions=False
        )

    assert result.exit_code == 0, result.output
    assert "imp_missing" in result.stdout
    assert "moneybin import history" in result.stdout
