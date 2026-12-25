# TestConfirmationEnvelopeData tests the module-private _confirmation_envelope_data builder:
# pyright: reportPrivateUsage=false
"""Tests for import CLI commands.

Tests CLI-specific functionality: argument parsing, exit codes, error handling.
Business logic is tested in the import_service tests.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.services.import_service import (
    BatchImportResult,
    ImportResult,
    PerFileResult,
)


def _make_batch_result(
    *,
    path: str = "test.ofx",
    status: str = "imported",
    source_type: str | None = "ofx",
    rows_loaded: int = 15,
    error: str | None = None,
    transforms_applied: bool = True,
) -> BatchImportResult:
    """Factory for BatchImportResult covering the single-file batch shape."""
    return BatchImportResult(
        per_file=[
            PerFileResult(
                path=path,
                status=status,  # type: ignore[arg-type]
                source_type=source_type,
                rows_loaded=rows_loaded,
                import_id="abc123" if status == "imported" else None,
                error=error,
            )
        ],
        transforms_applied=transforms_applied,
        transforms_duration_seconds=None,
    )


class TestImportFilesCommand:
    """Test the 'import files' CLI command."""

    @pytest.fixture
    def runner(self) -> CliRunner:
        return CliRunner()

    @pytest.fixture
    def mock_import_files(self, mocker: Any) -> MagicMock:
        """Mock the import_files (batch) service function."""
        return mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=_make_batch_result(),
        )

    @pytest.fixture
    def mock_import_file(self, mocker: Any) -> MagicMock:
        """Mock the import_file (single-file with knobs) service function."""
        return mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=ImportResult(
                outcome="imported",
                file_path="test.ofx",
                file_type="ofx",
                accounts=2,
                transactions=15,
            ),
        )

    @pytest.fixture
    def mock_get_database(self, mocker: Any) -> MagicMock:
        """Mock get_database to avoid requiring a real encrypted database."""
        return mocker.patch(
            "moneybin.database.get_database",
            return_value=MagicMock(),
        )

    def test_import_files_success(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Single-file import always uses import_file directly (not the batch service).

        Changed from the original batch-for-no-knobs behavior: single-path
        invocations now always call import_file so ImportConfirmationRequiredError
        can bubble to the CLI handler.
        """
        test_file = tmp_path / "test.ofx"
        test_file.touch()

        result = runner.invoke(app, ["files", str(test_file)])
        assert result.exit_code == 0, result.output
        mock_import_file.assert_called_once()
        call_kwargs = mock_import_file.call_args.kwargs
        assert call_kwargs["refresh"] is True
        assert call_kwargs["force"] is False
        assert call_kwargs["confirm"] is False
        assert call_kwargs["actor_kind"] == "human"

    def test_import_files_no_refresh(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--no-refresh forwards refresh=False to import_file."""
        test_file = tmp_path / "test.ofx"
        test_file.touch()

        result = runner.invoke(app, ["files", str(test_file), "--no-refresh"])
        assert result.exit_code == 0, result.output
        call_kwargs = mock_import_file.call_args.kwargs
        assert call_kwargs["refresh"] is False

    def test_import_files_with_institution(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--institution routes a single-file call through the legacy import_file."""
        test_file = tmp_path / "test.qfx"
        test_file.touch()

        result = runner.invoke(
            app, ["files", str(test_file), "--institution", "Wells Fargo"]
        )
        assert result.exit_code == 0, result.output
        mock_import_file.assert_called_once_with(
            file_path=test_file,
            refresh=True,
            institution="Wells Fargo",
            force=False,
            interactive=False,
            account=None,
            new_account=None,
            format_name=None,
            overrides=None,
            sign=None,
            date_format=None,
            number_format=None,
            save_format=True,
            sheet=None,
            delimiter=None,
            encoding=None,
            no_row_limit=False,
            no_size_limit=False,
            confirm=False,
            actor_kind="human",
            account_bindings=None,
        )

    def test_import_files_force_flag(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--force is forwarded to import_file as force=True."""
        test_file = tmp_path / "test.ofx"
        test_file.touch()

        result = runner.invoke(app, ["files", str(test_file), "--force"])
        assert result.exit_code == 0, result.output
        call_kwargs = mock_import_file.call_args.kwargs
        assert call_kwargs["force"] is True

    @pytest.mark.parametrize("command", [["files"], ["confirm", "--accept"]])
    def test_a_repeated_file_exits_zero_and_says_nothing_to_do(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
        command: list[str],
    ) -> None:
        test_file = tmp_path / "test.csv"
        test_file.write_text("Date,Amount,Memo\n")
        mock_import_file.return_value = ImportResult(
            file_path=str(test_file),
            file_type="tabular",
            import_id="first123",
            already_imported=True,
            outcome="already_imported",
        )
        args = [command[0], str(test_file), *command[1:]]

        text = runner.invoke(app, args)
        assert text.exit_code == 0, text.output
        assert "Already imported, nothing to do" in text.stdout
        assert "--force" in text.stdout
        assert "rows" not in text.stdout

        machine = runner.invoke(app, [*args, "--output", "json"])
        assert machine.exit_code == 0, machine.output
        payload = json.loads(machine.stdout)
        row = payload["data"]
        if command == ["files"]:
            assert (row["already_imported_count"], row["imported_count"]) == (1, 0)
            [row] = row["files"]
        assert (row["status"], row["import_id"]) == ("already_imported", "first123")
        assert not any("import revert" in a for a in payload["actions"])

    def test_a_file_error_is_a_classified_envelope(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """import_file raising ValueError surfaces as a classified error envelope.

        The classification happens in handle_cli_errors, which owns every
        exception it recognizes on this path — hence a real `error.code` rather
        than the bare exception class name.
        """
        test_file = tmp_path / "test.ofx"
        test_file.touch()
        mock_import_file.side_effect = ValueError("bad file")

        result = runner.invoke(app, ["files", str(test_file)])
        assert result.exit_code == 1

        result = runner.invoke(app, ["files", str(test_file), "--output", "json"])
        assert result.exit_code == 1
        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["error"]["code"] == "infra_invalid_input"
        assert payload["error"]["message"] == "bad file"

    def test_import_files_not_found(
        self,
        runner: CliRunner,
    ) -> None:
        """Exit code 1 when a single missing file is passed (typo detection)."""
        result = runner.invoke(app, ["files", "/nonexistent/file.ofx"])
        assert result.exit_code == 1

    def test_single_file_tcc_denial_is_classified_not_a_traceback(
        self,
        runner: CliRunner,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The headline scenario: a TCC-blocked single-file import.

        `Path.exists()` is itself a raising call — pathlib only swallows
        ENOENT/ENOTDIR/EBADF/ELOOP, so a macOS TCC denial (EPERM) propagates
        out of the preflight check. When that check sat outside
        `handle_cli_errors`, this exact invocation produced an unhandled
        traceback instead of the Full Disk Access guidance the affordance
        exists to give.

        The path sits under `~/Documents` and the platform is pinned to Darwin
        because together those select the Full-Disk-Access branch of
        `permission_advice` — an EPERM on another platform, or elsewhere on
        macOS, correctly gets generic advice instead. Pinning rather than
        skipping keeps this running on Linux CI: like
        `test_permission_advice.py`, it asserts OUR branching for a given
        platform, not the host's actual behavior.
        """
        monkeypatch.setattr("moneybin.errors.platform.system", lambda: "Darwin")
        target = Path.home() / "Documents" / "statement.qfx"
        real_exists = Path.exists

        def _deny(self: Path, **kwargs: Any) -> bool:
            # Scoped to the target so the privacy-log writer's own path checks
            # keep working — a blanket denial makes this test log write failures.
            if self == target:
                raise PermissionError(1, "Operation not permitted", str(target))
            return real_exists(self, **kwargs)

        monkeypatch.setattr(Path, "exists", _deny)

        result = runner.invoke(app, ["files", str(target), "--output", "json"])

        assert result.exit_code == 1, result.output
        assert result.exception is None or isinstance(result.exception, SystemExit), (
            f"unhandled exception leaked: {result.exception!r}"
        )
        import json

        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["error"]["code"] == "infra_permission_denied"
        assert "Full Disk Access" in payload["error"]["hint"]

    def test_import_files_batch_continues_past_missing_file(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Multi-file batches defer missing-file handling to ImportService.

        The CLI must NOT abort the batch when one path doesn't exist —
        ImportService.import_files() records the FileNotFoundError as a
        PerFileResult(status="failed") so the surviving files still
        import. Mirrors the docstring contract: "Per-file failures do
        not abort the batch."
        """
        good = tmp_path / "good.ofx"
        good.touch()
        missing = tmp_path / "missing.ofx"
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(good),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="x",
                ),
                PerFileResult(
                    path=str(missing),
                    status="failed",
                    source_type=None,
                    error="FileNotFoundError",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(good), str(missing)])
        # The surviving file remains in the receipt, but a requested file
        # failed, so the batch is a nonzero partial outcome.
        assert result.exit_code == 1, result.output
        mock_import_files.assert_called_once_with(
            [str(good), str(missing)],
            refresh=True,
            force=False,
            interactive=False,
            confirm=False,
            actor_kind="human",
        )

    def test_import_files_variadic_paths(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Multiple positional paths are forwarded as a list."""
        a = tmp_path / "a.ofx"
        b = tmp_path / "b.ofx"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="x",
                ),
                PerFileResult(
                    path=str(b),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="y",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(a), str(b)])
        assert result.exit_code == 0, result.output
        mock_import_files.assert_called_once_with(
            [str(a), str(b)],
            refresh=True,
            force=False,
            interactive=False,
            confirm=False,
            actor_kind="human",
        )

    def test_import_files_multi_file_with_knobs_warns(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Per-file flags + multi-file warn and still route through the batch path."""
        a = tmp_path / "a.ofx"
        b = tmp_path / "b.ofx"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="x",
                ),
                PerFileResult(
                    path=str(b),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="y",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(
            app,
            ["files", str(a), str(b), "--institution", "Wells Fargo"],
        )
        assert result.exit_code == 0, result.output
        mock_import_files.assert_called_once()

    def test_import_files_output_json(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--output json emits the envelope shape with batch fields under data."""
        import json

        # A replayed sign override on the imported file: the JSON must carry the
        # signal's VALUE, not merely the key. A key that is always present and
        # always False would satisfy a presence check while telling a scripted
        # caller nothing.
        mock_import_file.return_value = ImportResult(
            outcome="imported",
            file_path="test.ofx",
            file_type="ofx",
            accounts=2,
            transactions=15,
            sign_override_replayed=True,
        )
        test_file = tmp_path / "test.ofx"
        test_file.touch()
        result = runner.invoke(app, ["files", str(test_file), "--output", "json"])
        assert result.exit_code == 0, result.output
        # stdout, not output: the replay note goes to stderr, and parsing here
        # doubles as the proof that it stays out of the JSON document.
        payload = json.loads(result.stdout)
        assert payload["data"]["imported_count"] == 1
        assert payload["data"]["total_count"] == 1
        assert "files" in payload["data"]
        assert payload["summary"]["sensitivity"] == "low"
        # The single-file success entry must carry both sign signals, matching
        # the batch path — JSON-output agents see the same shape regardless of
        # single-vs-multi-file invocation. sign_override_replayed is the only
        # channel a scripted caller has for "a saved --sign override replayed and
        # the card detector was skipped"; the TTY path echoes it to stderr. The
        # two signals are distinct — the False proves they aren't crossed.
        assert payload["data"]["files"][0]["sign_override_replayed"] is True
        assert payload["data"]["files"][0]["sign_correction_suggested"] is False
        assert payload["data"]["files"][0]["sign_assumed"] is None

    def test_text_mode_shows_sign_assumed_attention_line(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """`sign_assumed` surfaces the attention line the log record used to.

        The ambiguous-mapping log record used to be the only notice of this;
        it is now INFO, and this line is the user-facing replacement.
        """
        mock_import_file.return_value = ImportResult(
            outcome="imported",
            file_path="test.ofx",
            file_type="ofx",
            accounts=2,
            transactions=15,
            sign_assumed="negative_is_expense",
        )
        test_file = tmp_path / "test.ofx"
        test_file.touch()

        result = runner.invoke(app, ["files", str(test_file)])

        assert result.exit_code == 0, result.output
        assert "Sign convention assumed: negative_is_expense" in result.output
        assert "--sign negative_is_income" in result.output

    def test_text_mode_omits_sign_assumed_attention_line_when_unset(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """No attention line when the sign convention was never ambiguous."""
        mock_import_file.return_value = ImportResult(
            outcome="imported",
            file_path="test.ofx",
            file_type="ofx",
            accounts=2,
            transactions=15,
        )
        test_file = tmp_path / "test.ofx"
        test_file.touch()

        result = runner.invoke(app, ["files", str(test_file)])

        assert result.exit_code == 0, result.output
        assert "Sign convention assumed" not in result.output

    def test_batch_envelope_sensitivity_medium_when_confirmation_payload_present(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Batch envelope is sensitivity=medium with any confirmation_payload.

        Those payloads include detector samples (description / merchant
        cells) and must match the single-file confirmation_required
        envelope's medium tier so agents apply the same consent gate to
        batch proposals.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.ofx"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="confirmation_required",
                    source_type=None,
                    rows_loaded=0,
                    import_id=None,
                    confirmation_payload={
                        "channel": "tabular",
                        "samples": {"Memo": ["Coffee", "Lunch"]},
                    },
                ),
                PerFileResult(
                    path=str(b),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="x",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])
        assert result.exit_code == 1, result.output
        payload = json.loads(result.output)
        assert payload["summary"]["sensitivity"] == "medium"

    def test_batch_confirmation_payload_is_unredacted_in_cli_json(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """The multi-file twin of the single-file leak, and it escapes the same way.

        ``render_or_json`` derives its redaction walk from
        ``type(envelope.data)``, and this path hands it a bare dict — a dict
        carries no ``Annotated`` field, so ``has_active_transform`` is False and
        the walk never starts. Nothing below it is reached either, including the
        ``ImportConfirmationPayload`` nested here, whose ``source_account_key``
        is declared ACCOUNT_IDENTIFIER precisely so it masks.

        On the OFX channel that key is the ``<ACCTID>`` the *institution*
        issued — a real account number. MoneyBin's own minted account ids
        (``proposed_account_id``, ``candidates[].account_id``) and the
        positional ``proposal_ref`` are RECORD_ID and must stay readable: they
        are what a caller binds to, so masking them would break the confirm gate
        without protecting anything. Both directions are asserted so a future
        declaration that confuses the two identifiers fails here.
        """
        import json

        from moneybin.services.account_resolution_types import (
            AccountCandidate,
            AccountProposal,
        )

        # Two files on purpose: one path takes the single-file branch, which is
        # already covered by its own leak test. This must exercise
        # `_batch_payload`, and only a real multi-file invocation reaches it.
        ofx = tmp_path / "statement.ofx"
        other = tmp_path / "b.ofx"
        ofx.touch()
        other.touch()
        acctid = "000123456789"
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(ofx),
                    status="confirmation_required",
                    source_type=None,
                    rows_loaded=0,
                    import_id=None,
                    confirmation_payload={
                        "channel": "ofx",
                        "account_proposals": [
                            AccountProposal(
                                source_account_key=acctid,
                                proposed_account_id="prov12345678",
                                is_new=True,
                                candidates=(
                                    AccountCandidate(
                                        account_id="cand87654321",
                                        account_name="Checking",
                                        confidence=0.5,
                                        signal="name",
                                    ),
                                ),
                            ).to_dict(
                                proposal_ref="@0", suggested_name="Example Checking"
                            )
                        ],
                    },
                ),
                PerFileResult(
                    path=str(other),
                    status="imported",
                    source_type="ofx",
                    rows_loaded=1,
                    import_id="x",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(ofx), str(other), "--output", "json"])

        payload = json.loads(result.output)
        proposal = payload["data"]["files"][0]["confirmation_payload"][
            "account_proposals"
        ][0]
        # Local CLI JSON is unredacted.
        assert proposal["source_account_key"] == acctid
        # MoneyBin's own ids and the positional referent: readable, because
        # these are what an answer names.
        assert proposal["proposal_ref"] == "@0"
        assert proposal["proposed_account_id"] == "prov12345678"
        assert proposal["candidates"][0]["account_id"] == "cand87654321"
        # The stamp survives the redaction cut: the declaration has to match.
        # A bare dict lets render_or_json derive neither the tier nor the
        # audited classes, so the same bytes MCP calls critical would ship as
        # medium here and the privacy-audit row would inherit it. Declared from
        # the same ImportConfirmationPayload MCP uses.
        assert payload["summary"]["sensitivity"] == "critical"

    def test_failed_file_json_carries_error_code_and_hint(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A failed file's JSON row carries error, error_code, and hint.

        The envelope shape stays "ok" so callers retain the established
        per-file projection, while the command exit reports the partial outcome.
        `error_code` is what a scripted caller branches on and `hint` is the
        only thing that tells it how to recover — the classified message alone
        names the problem without naming the fix.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: a.csv",
                    error_code="infra_permission_denied",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
                PerFileResult(
                    path=str(b),
                    status="imported",
                    source_type="csv",
                    rows_loaded=3,
                    import_id="x",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])
        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        assert payload["status"] == "ok"
        failed_row = payload["data"]["files"][0]
        assert failed_row["error"] == "Operation not permitted: a.csv"
        assert failed_row["error_code"] == "infra_permission_denied"
        assert failed_row["hint"] == "💡 Grant Full Disk Access, then restart."
        # The imported row must not sprout empty error keys — a scripted caller
        # tests for the key's presence, not its truthiness.
        imported_row = payload["data"]["files"][1]
        assert "error" not in imported_row
        assert "error_code" not in imported_row
        assert "hint" not in imported_row

    def test_unclassified_failure_json_omits_error_code_and_hint(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """An unclassified failure reports the class name with no code or hint.

        The privacy invariant: raw ``str(e)`` can embed file contents, so an
        exception MoneyBin doesn't recognize surfaces only its type name — and
        must not acquire a code or a hint it was never classified with.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="RuntimeError",
                ),
                PerFileResult(
                    path=str(b),
                    status="imported",
                    source_type="csv",
                    rows_loaded=3,
                    import_id="x",
                ),
            ],
            transforms_applied=True,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])
        assert result.exit_code == 1, result.output
        failed_row = json.loads(result.stdout)["data"]["files"][0]
        assert failed_row["error"] == "RuntimeError"
        assert "error_code" not in failed_row
        assert "hint" not in failed_row

    def test_all_failed_batch_reports_error_status_and_exits_nonzero(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A batch where every file failed is a failure on the CLI too.

        Parity with the MCP ``import_files`` tool: a nightly script running
        ``moneybin import files *.csv --output json`` must not read ``ok`` and
        exit 0 when nothing landed.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: a.csv",
                    error_code="infra_permission_denied",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
                PerFileResult(
                    path=str(b),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: b.csv",
                    error_code="infra_permission_denied",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])
        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["error"]["code"] == "infra_permission_denied"
        # The batch message counts rather than hoisting one file's reason; the
        # per-file detail stays in data.files[].
        assert "all 2 file(s)" in payload["error"]["message"]
        assert len(payload["data"]["files"]) == 2

    def test_all_failed_batch_exits_nonzero_in_text_mode(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """The non-zero exit is not conditional on --output json.

        A shell pipeline checking ``$?`` gets the same verdict as an agent
        parsing the envelope.
        """
        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(path=str(a), status="failed", source_type=None),
                PerFileResult(path=str(b), status="failed", source_type=None),
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )
        result = runner.invoke(app, ["files", str(a), str(b)])
        assert result.exit_code == 1, result.output

    def test_text_mode_batch_shows_why_a_file_failed(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Text mode is the CLI default, so it cannot be the silent one.

        The batch renderer printed only `❌ <path> [?] — 0 rows`, dropping the
        per-file `error` and `hint` the rest of this change adds. That made the
        recovery advice reachable only via `--output json` — the headline
        scenario said nothing useful to a human running the bare command.
        """
        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: a.csv",
                    error_code="infra_permission_denied",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
                PerFileResult(
                    path=str(b), status="imported", source_type="tabular", rows_loaded=3
                ),
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(a), str(b)])

        # A saved file does not erase the failed requested file. Text callers
        # need the same nonzero partial-outcome signal as JSON callers while
        # retaining both rows' facts in the receipt.
        assert result.exit_code == 1, result.output
        assert "! Import partially completed" in result.stdout
        rendered = " ".join(result.stdout.split())
        assert "Operation not permitted" in rendered
        assert "Grant Full Disk Access" in rendered

    def test_batch_with_a_failed_file_declares_medium_sensitivity(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """`error`/`hint` are DESCRIPTION-tier prose, so the batch is medium.

        `ImportPerFileRow` annotates both as `DataClass.DESCRIPTION`, which the
        MCP path derives MEDIUM from. The CLI derives its tier inline and only
        looked at `confirmation_payload`, so once this change started putting
        `error`/`hint` on the wire the CLI under-declared the same data as
        `low` — and the paired privacy-audit row inherited that.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: a.csv",
                    error_code="infra_permission_denied",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
                PerFileResult(
                    path=str(a), status="imported", source_type="tabular", rows_loaded=1
                ),
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])

        payload = json.loads(result.stdout)
        assert payload["summary"]["sensitivity"] == "medium"

    def test_single_file_failure_keeps_the_batch_payload(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """One unreadable file reports like a one-file batch, not like a bare error.

        A file-attributable failure is part of the import contract: the batch
        path and the MCP `import_files` tool both answer with counts plus a
        `data.files[]` row. Routing the single-file path to `handle_cli_errors`
        instead answers `data: []`, so a script reading `data.files[0].hint`
        works for two paths and breaks for one — the same recovery advice this
        change exists to deliver, missing on the most common invocation.
        """
        import json

        test_file = tmp_path / "statement.csv"
        test_file.touch()
        mock_import_file.side_effect = PermissionError(
            1, "Operation not permitted", str(test_file)
        )

        result = runner.invoke(app, ["files", str(test_file), "--output", "json"])

        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["data"]["imported_count"] == 0
        assert payload["data"]["failed_count"] == 1
        assert payload["data"]["total_count"] == 1
        files = payload["data"]["files"]
        assert len(files) == 1
        assert files[0]["path"] == str(test_file)
        assert files[0]["status"] == "failed"
        assert files[0]["error"] == f"Operation not permitted: {test_file}"
        assert files[0]["error_code"] == "infra_permission_denied"
        # The hint text is platform-specific (Full Disk Access on macOS, chmod
        # advice elsewhere), so pin its presence, not its wording.
        assert files[0]["hint"]
        assert payload["error"]["code"] == "infra_permission_denied"
        # Same DESCRIPTION-tier prose as the batch path, so the same tier.
        assert payload["summary"]["sensitivity"] == "medium"

    def test_single_file_failure_carries_the_structured_permission_details(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """`details` is what an agent branches on, so it must reach the wire.

        `data-recovery-contract.md` promises `errno` and `platform` on every
        permission failure plus `protected_root` when the macOS branch fires.
        Routing this path through `per_file_failure` is what made it a per-file
        row, and the 3-tuple it used to return dropped `details` at the source
        — leaving an agent to grep the `hint` prose for "Full Disk Access" to
        learn what `protected_root` already states.

        Darwin is pinned so the conjunction under test is the code's, not the
        runner's; CI is Linux.
        """
        import json

        monkeypatch.setattr("moneybin.errors.platform.system", lambda: "Darwin")
        blocked = Path.home() / "Documents" / "statement.csv"
        test_file = tmp_path / "statement.csv"
        test_file.touch()
        mock_import_file.side_effect = PermissionError(
            1, "Operation not permitted", str(blocked)
        )

        result = runner.invoke(app, ["files", str(test_file), "--output", "json"])

        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        details = payload["data"]["files"][0]["details"]
        assert details["errno"] == 1
        assert details["platform"] == "Darwin"
        assert details["protected_root"] == "~/Documents"
        # One failed file is trivially unanimous, so the batch level carries it
        # too — that is the level a caller checking `.error` reads first.
        assert payload["error"]["details"]["protected_root"] == "~/Documents"

    def test_preflight_denial_keeps_the_batch_payload(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The headline TCC case fails at the preflight, not inside import_file.

        `pathlib` only swallows ENOENT/ENOTDIR/EBADF/ELOOP, so an EPERM denial
        propagates out of `Path.exists()` before any import runs — which makes
        the preflight, not `svc.import_file`, where a blocked
        `~/Documents/statement.csv` actually lands. Letting
        `handle_cli_errors` claim it there answered `data: []` for the one
        scenario this affordance exists for, while every sibling path (a denial
        inside `import_file`, the batch loop, MCP) answered `data.files[]`.
        """
        import json

        target = tmp_path / "statement.csv"
        target.touch()
        real_exists = Path.exists

        def _exists(self: Path) -> bool:
            # Scoped to the target so settings/profile lookups still resolve.
            if self == target:
                raise PermissionError(1, "Operation not permitted", str(target))
            return real_exists(self)

        monkeypatch.setattr(Path, "exists", _exists)

        result = runner.invoke(app, ["files", str(target), "--output", "json"])

        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["data"]["failed_count"] == 1
        assert payload["data"]["total_count"] == 1
        row = payload["data"]["files"][0]
        assert row["status"] == "failed"
        assert row["error_code"] == "infra_permission_denied"
        assert row["hint"]
        # The import must never have been attempted — the preflight is the
        # whole point of failing before the database is opened.
        mock_import_file.assert_not_called()

    def test_command_level_failure_keeps_the_bare_error_envelope(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A locked database is not a failed file, and must not be dressed as one.

        The isolating half of the test above: only file-attributable failures
        become a `data.files[]` row. Reporting a locked database as
        ``failed_count: 1`` would tell a script the file is bad when the file
        was never read — the honest answer is the classified error envelope.
        """
        import json

        from moneybin.database import DatabaseLockError

        test_file = tmp_path / "statement.csv"
        test_file.touch()
        mock_import_file.side_effect = DatabaseLockError("locked by pid 123")

        result = runner.invoke(app, ["files", str(test_file), "--output", "json"])

        assert result.exit_code == 1, result.output
        payload = json.loads(result.stdout)
        assert payload["status"] == "error"
        assert payload["error"]["code"] == "infra_database_locked"
        assert payload["data"] == []

    def test_text_mode_single_file_shows_why_it_failed(
        self,
        runner: CliRunner,
        mock_import_file: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """The single-file failure reaches the shared renderer, hint included.

        Text is the CLI default. Falling through to the batch renderer is what
        keeps one code path printing the error and hint for both invocations —
        a second renderer here is how the batch path went silent in the first
        place.
        """
        test_file = tmp_path / "statement.csv"
        test_file.touch()
        mock_import_file.side_effect = PermissionError(
            1, "Operation not permitted", str(test_file)
        )

        result = runner.invoke(app, ["files", str(test_file)])

        assert result.exit_code == 1, result.output
        assert "× Import incomplete" in result.stdout
        # Aligned with the success receipt, whose longest label this one lacks.
        assert "Files:        0 of 1 imported" in result.stdout
        assert "Recovery" in result.stdout

    def test_clean_batch_stays_low_sensitivity(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """The bump is conditional — an all-imported batch carries no prose.

        Pairs with the test above so the fix can't be satisfied by declaring
        everything medium, which would over-gate every successful import.
        """
        import json

        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a), status="imported", source_type="tabular", rows_loaded=1
                )
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(a), str(b), "--output", "json"])

        payload = json.loads(result.stdout)
        assert payload["summary"]["sensitivity"] == "low"

    def test_complete_batch_receipt_shows_checkmark_and_import_id(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A fully-imported batch gets the success checkmark and the import id.

        Also asserts the files-imported summary. `import history`/`import
        revert` use the id — a bare 'Import complete' with no id left the
        receipt naming no way to act on what it just reported saving.
        """
        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        # _make_batch_result's default per_file already carries
        # import_id="abc123" and rows_loaded=15 for status="imported".

        result = runner.invoke(app, ["files", str(a), str(b)])

        assert result.exit_code == 0, result.output
        assert "Import complete" in result.stdout
        assert "1 of 1 imported" in result.stdout
        assert "abc123" in result.stdout
        # A checkmark precedes the title text on the fully-complete outcome.
        title_line = next(
            line for line in result.stdout.splitlines() if "Import complete" in line
        )
        assert title_line.strip() != "Import complete"

    def test_text_mode_batch_stays_quiet_under_quiet_flag(
        self,
        runner: CliRunner,
        mock_import_files: MagicMock,
        mock_get_database: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Quiet keeps the requested receipt and its recovery facts."""
        a = tmp_path / "a.csv"
        b = tmp_path / "b.csv"
        a.touch()
        b.touch()
        mock_import_files.return_value = BatchImportResult(
            per_file=[
                PerFileResult(
                    path=str(a),
                    status="failed",
                    source_type=None,
                    error="Operation not permitted: a.csv",
                    hint="💡 Grant Full Disk Access, then restart.",
                ),
                PerFileResult(
                    path=str(a), status="imported", source_type="tabular", rows_loaded=1
                ),
            ],
            transforms_applied=False,
            transforms_duration_seconds=None,
        )

        result = runner.invoke(app, ["files", str(a), str(b), "--quiet"])

        assert result.exit_code == 1, result.output
        assert "Saved" in result.stdout
        assert "Failed" in result.stdout
        assert "Grant Full Disk Access" in result.stdout


class TestImportStatusCommand:
    """Test the 'import status' CLI command."""

    @pytest.fixture
    def runner(self) -> CliRunner:
        return CliRunner()

    @pytest.fixture
    def _mock_settings(self, mocker: Any, tmp_path: Path) -> MagicMock:
        """Mock get_settings so database.path points to tmp_path."""
        mock_settings = MagicMock()
        mock_settings.database.path = tmp_path / "moneybin.duckdb"
        mocker.patch(
            "moneybin.config.get_settings",
            return_value=mock_settings,
        )
        return mock_settings

    def test_status_no_database(
        self,
        runner: CliRunner,
        _mock_settings: MagicMock,
    ) -> None:
        """Test exit code 1 when database does not exist."""
        result = runner.invoke(app, ["status"])
        assert result.exit_code == 1

    def test_status_empty_database(
        self,
        runner: CliRunner,
        mocker: Any,
        tmp_path: Path,
        _mock_settings: MagicMock,
    ) -> None:
        """Test status with database that has no raw tables."""
        import duckdb

        db_path = tmp_path / "moneybin.duckdb"
        conn = duckdb.connect(str(db_path))
        conn.close()

        mock_db = MagicMock()
        mock_db.__enter__ = MagicMock(return_value=mock_db)
        mock_db.__exit__ = MagicMock(return_value=False)
        mock_db.execute.return_value.fetchall.return_value = []
        mocker.patch("moneybin.database.get_database", return_value=mock_db)

        result = runner.invoke(app, ["status"])
        assert result.exit_code == 0
        assert "No imported data found" in result.output

    def test_status_with_data(
        self,
        runner: CliRunner,
        mocker: Any,
        tmp_path: Path,
        _mock_settings: MagicMock,
    ) -> None:
        """Test status with populated raw tables."""
        import duckdb

        db_path = tmp_path / "moneybin.duckdb"
        conn = duckdb.connect(str(db_path))
        conn.execute("CREATE SCHEMA IF NOT EXISTS raw")
        conn.execute(
            "CREATE TABLE raw.ofx_transactions (id INT, date_posted_source_date DATE)"
        )
        conn.execute(
            "INSERT INTO raw.ofx_transactions VALUES (1, '2025-01-01'), (2, '2025-06-15')"
        )
        conn.close()

        # Mock get_database to return a real duckdb connection via a Database-like mock
        real_conn = duckdb.connect(str(db_path), read_only=True)
        mock_db = MagicMock()
        mock_db.__enter__ = MagicMock(return_value=mock_db)
        mock_db.__exit__ = MagicMock(return_value=False)
        mock_db.execute.side_effect = real_conn.execute
        mocker.patch("moneybin.database.get_database", return_value=mock_db)

        result = runner.invoke(app, ["status"])
        real_conn.close()
        assert result.exit_code == 0
        assert "ofx_transactions" in result.output
        assert "2 rows" in result.output


class TestConfirmationEnvelopeData:
    """`_confirmation_envelope_data` is the single CLI confirmation_required builder.

    It must produce the canonical `confirmation_payload_dict` shape (so the CLI
    and MCP `confirmation_required` envelopes cannot drift) plus a leading
    `status` field — including `bridge_payload` for the PDF bridge channel.
    """

    @staticmethod
    def _bridge_outcome() -> Any:
        from moneybin.extractors.confidence import Confidence
        from moneybin.services.import_confirmation import (
            BridgePayload,
            ConfirmationRequired,
        )

        return ConfirmationRequired(
            channel="pdf",
            confidence=Confidence(
                score=0.4, tier="low", flagged=(), missing_required=()
            ),
            proposed=BridgePayload(payload={"ir": "request"}),
            reason="validation_failure",
        )

    def test_bridge_payload_is_carried(self) -> None:
        from moneybin.cli.commands.import_cmd import _confirmation_envelope_data

        data = _confirmation_envelope_data(self._bridge_outcome())
        assert data.bridge_payload == {"ir": "request"}

    def test_matches_canonical_helper_plus_status(self) -> None:
        """The typed payload must carry the canonical dict field-for-field.

        Compared through ``asdict`` rather than by dropping the type: the type
        is what makes ``render_or_json`` walk the payload and mask the
        institution's account number, and the equality here is what keeps a new
        channel field from landing in ``confirmation_payload_dict`` alone and
        silently vanishing from the CLI envelope.
        """
        from dataclasses import asdict

        from moneybin.cli.commands.import_cmd import _confirmation_envelope_data
        from moneybin.services.import_confirmation import confirmation_payload_dict

        outcome = self._bridge_outcome()
        data = _confirmation_envelope_data(outcome)
        assert asdict(data) == {
            "status": "confirmation_required",
            **confirmation_payload_dict(outcome),
            "outcome": "needs_decision",
            "row_count": 0,
            "row_kind": "transactions",
        }


@pytest.mark.parametrize(
    ("values", "flag"),
    [
        (["1234567"], "--account-binding"),
        (["1234567=new", "1234567=acct_a"], "--account-binding"),
    ],
)
def test_parse_kv_refusal_keeps_the_raw_key_out_of_the_log(
    values: list[str],
    flag: str,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The key can be a raw source key; stderr shows it, the log file must not."""
    import typer

    from moneybin.cli.commands.import_cmd import (
        _parse_kv,  # pyright: ignore[reportPrivateUsage]
    )

    with caplog.at_level("DEBUG"), pytest.raises(typer.Exit):
        _parse_kv(values, flag=flag, fmt="REF=ACCOUNT_ID|new")

    assert "1234567" not in caplog.text
    assert "1234567" in capsys.readouterr().err


def test_parse_account_meta_refusal_keeps_the_raw_key_out_of_the_log(
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Same as ``_parse_kv``: a malformed --account-meta key goes to stderr only."""
    import typer

    from moneybin.cli.commands.import_cmd import (
        _parse_account_metadata,  # pyright: ignore[reportPrivateUsage]
    )

    with caplog.at_level("DEBUG"), pytest.raises(typer.Exit):
        _parse_account_metadata(["1234567"])

    assert "1234567" not in caplog.text
    assert "1234567" in capsys.readouterr().err
