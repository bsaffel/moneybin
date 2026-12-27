"""Tests for the smart-import confirmation flow in the CLI.

Tests the --confirm / --mapping flags on `import files` and the new
`import confirm` subcommand. Business logic (resolve_or_confirm) is
tested in the service layer tests; these tests verify CLI wiring only:
argument parsing, exit codes, error messages, and JSON envelope shape.
"""

from __future__ import annotations

import json
import logging
import re
import shlex
from dataclasses import replace
from datetime import date
from pathlib import Path
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
import typer
from typer.testing import CliRunner

from moneybin.cli.commands.import_cmd import app
from moneybin.cli.commands.import_inbox import app as import_inbox_app
from moneybin.cli.utils import get_terminal_policy
from moneybin.database import Database
from moneybin.extractors.confidence import Confidence
from moneybin.orchestration.refresh import RefreshResult
from moneybin.services.account_resolution_types import (
    AccountCandidate,
    AccountProposal,
    AccountProposalDict,
)
from moneybin.services.import_confirmation import (
    Channel,
    ConfirmationRequired,
    ImportConfirmationRequiredError,
    ProposedMapping,
    SignConventionProposal,
    TabularReadOptions,
)
from moneybin.services.import_request import ImportRequest
from moneybin.services.import_service import (
    BatchImportResult,
    BridgeApplyResult,
    CreatedAccount,
    ImportResult,
    PerFileResult,
)
from moneybin.services.inbox_service import (
    FinishedImport,
    InboxService,
    InboxSyncResult,
    RetriedFile,
)
from moneybin.services.ledger_overlap import LedgerOverlap
from tests.import_helpers import sent_options
from tests.moneybin.pdf_disclosure_helpers import (
    drain_cards_into_pending,
    make_inbox_settings,
)
from tests.moneybin.pdf_statement_fixtures import credits_first_card_bridge_response

runner = CliRunner()

_MINTED = (CreatedAccount(account_id="acct00000001", account_name="WF Checking"),)


def test_long_confirm_receipt_never_pages(mocker: Any) -> None:
    """Mutation receipts print in full even when they exceed terminal height."""
    from moneybin.cli.commands.import_cmd import (
        _confirm_receipt,  # pyright: ignore[reportPrivateUsage]  # receipt behavior
    )

    mocker.patch(
        "moneybin.cli.commands.import_cmd.get_terminal_policy",
        return_value=MagicMock(
            output="text", page=True, width=20, height=1, style=False, color=False
        ),
    )
    pager = mocker.patch("moneybin.cli.pager.page_text")

    _confirm_receipt("Import complete", [("Saved", "row " * 100)])

    pager.assert_not_called()


def _account_proposal_dict(
    source_account_key: str,
    ref: str = "@0",
    *,
    overlap: LedgerOverlap | None = None,
) -> AccountProposalDict:
    """One account proposal dict via the real serializer (guarantees the shape)."""
    return AccountProposal(
        source_account_key=source_account_key,
        proposed_account_id="prov12345678",
        is_new=True,
        candidates=(
            AccountCandidate(
                account_id="cand87654321",
                account_name="Checking",
                confidence=0.5,
                signal="name",
                overlap=overlap,
            ),
        ),
    ).to_dict(proposal_ref=ref, suggested_name="Example Checking")


def _make_import_result(**kwargs: Any) -> ImportResult:
    """Factory for ImportResult with sensible defaults."""
    defaults: dict[str, Any] = {
        "file_path": "test.csv",
        "file_type": "csv",
        "accounts": 1,
        "transactions": 5,
        "outcome": "imported",
        "import_id": "abc123",
    }
    defaults.update(kwargs)
    return ImportResult(**defaults)


def _make_confirmation_error(
    *,
    tier: str = "medium",
    score: float = 0.55,
    flagged: tuple[str, ...] = ("description",),
    missing_required: tuple[str, ...] = (),
    field_mapping: dict[str, str] | None = None,
    unmapped: tuple[str, ...] = ("Notes",),
    reason: str = "unknown_layout",
    retry_read_options: TabularReadOptions | None = None,
) -> ImportConfirmationRequiredError:
    """Build an ImportConfirmationRequiredError with testable defaults."""
    if field_mapping is None:
        field_mapping = {"date": "Date", "amount": "Amount", "description": "Memo"}
    proposed = ProposedMapping(
        field_mapping=field_mapping,
        sample_values={
            "date": ["2025-01-01", "2025-01-02"],
            "amount": ["-50.00", "100.00"],
            "description": ["Coffee", "Paycheck"],
        },
        unmapped_columns=unmapped,
    )
    confidence = Confidence(
        score=score,
        tier=tier,  # type: ignore[arg-type]
        flagged=flagged,
        missing_required=missing_required,
    )
    outcome = ConfirmationRequired(
        channel="tabular",
        confidence=confidence,
        proposed=proposed,
        reason=reason,  # type: ignore[arg-type]  # test fixture accepts every reason
        samples=dict(proposed.sample_values),
        retry_read_options=retry_read_options,
    )
    return ImportConfirmationRequiredError(outcome)


def _make_sign_confirmation_error() -> ImportConfirmationRequiredError:
    """Build a PDF sign-convention ImportConfirmationRequiredError."""
    outcome = ConfirmationRequired(
        channel="pdf",
        confidence=Confidence(
            score=1.0,
            tier="high",
            flagged=(),
            missing_required=(),
        ),
        proposed=SignConventionProposal(
            sign_convention="negative_is_income",
            evidence=("Minimum Payment Due", "New Balance"),
            sample_rows=[
                {
                    "description": "COFFEE SHOP",
                    "as_printed": "12.50",
                    "as_recorded": "-12.50",
                }
            ],
        ),
        reason="sign_convention",
        error_message=(
            "This looks like a credit-card statement "
            "(matched: Minimum Payment Due, New Balance). Charges will be "
            "recorded as expenses and payments as credits."
        ),
    )
    return ImportConfirmationRequiredError(outcome)


@pytest.mark.parametrize("prior_sign", [None, "negative_is_expense"])
def test_pdf_sign_recoveries_keep_the_account_pin(prior_sign: str | None) -> None:
    """A PDF sign recovery must not silently drop the caller's account identity.

    The sign gate fires *before* the account gate on PDF, so this is the command
    a user actually gets back from ``import files statement.pdf --account
    acc_existing``. The tabular branch already threads the account-identity
    options through; this branch built both strings from the file path alone, so
    pasting exactly what MoneyBin printed dropped the pin and fell back to
    auto-matching — the "it bound whatever it worked out for itself" failure
    this whole gate exists to close.

    Both framings are checked because they are separate return statements: a fix
    applied to the first-contact branch alone still drops the pin on the
    self-healed-recipe path.

    The binding is keyed by ``@0``. A *raw* source key cannot ride along —
    ``actions[]`` sits outside the redaction walk and this path has no proposals
    to re-key from, so it is dropped and announced instead; that half is pinned
    by the test below. What must never happen, and what this test guards, is the
    pin disappearing with nothing said.
    """
    from moneybin.cli.commands.import_cmd import (
        _sign_recovery_commands,  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
    )

    actions = _sign_recovery_commands(  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
        "statement.pdf",
        ImportRequest(
            institution="Wells Fargo",
            account="acc existing",
            account_bindings={"@0": "new"},
            account_metadata={"@0": {"account_name": "Owner's Card"}},
        ),
        channel="pdf",
        proposed_sign="negative_is_income",
        prior_sign=prior_sign,
    )

    assert len(actions) == 2
    for action in actions:
        tokens = shlex.split(action.split(": ", 1)[1])
        assert "--account" in tokens
        assert tokens[tokens.index("--account") + 1] == "acc existing"
        assert "--institution" in tokens
        assert tokens[tokens.index("--institution") + 1] == "Wells Fargo"
        assert "--account-binding" in tokens
        assert tokens[tokens.index("--account-binding") + 1] == "@0=new"
        assert "--account-meta" in tokens
        assert (
            tokens[tokens.index("--account-meta") + 1] == "@0:account_name=Owner's Card"
        )


@pytest.mark.parametrize("prior_sign", [None, "negative_is_expense"])
def test_pdf_sign_recoveries_drop_a_raw_source_key_but_say_so(
    prior_sign: str | None,
) -> None:
    """A raw key cannot be printed here, so the caller is told to re-send it.

    The sign gate fires before the account gate on PDF, so unlike the
    account-gate recoveries this path has no ``account_proposals`` to re-key a
    raw ``source_account_key`` against — and printing it verbatim would put an
    OFX ``<ACCTID>`` or a PDF's issuer+last4 into ``actions[]``, which the
    redaction walk does not reach.

    Dropping it silently would be worse than either: the caller pastes a command
    that looks complete, the pin is gone, and the import binds whatever matching
    infers. So the omission is announced and counted.
    """
    from moneybin.cli.commands.import_cmd import (
        _sign_recovery_commands,  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
    )

    actions = _sign_recovery_commands(  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
        "statement.pdf",
        ImportRequest(
            institution=None,
            account=None,
            new_account=None,
            account_bindings={"chase_1234": "new"},
            account_metadata={"chase_1234": {"account_name": "Owner's Card"}},
        ),
        channel="pdf",
        proposed_sign="negative_is_income",
        prior_sign=prior_sign,
    )

    assert len(actions) == 2
    for action in actions:
        assert "chase_1234" not in action, action
        assert "re-supply your 2 source-key-keyed account answer(s)" in action, action


def test_tabular_sign_recoveries_preserve_confirmation_inputs() -> None:
    """Both sign choices losslessly serialize every public confirmation input."""
    from moneybin.cli.commands.import_cmd import (
        _sign_recovery_commands,  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
    )

    actions = _sign_recovery_commands(  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
        "Owner's card.csv",
        ImportRequest(
            overrides={"description": "Merchant Name"},
            save_format=False,
            account="acct explicit",
            new_account="Owner's Card",
            account_bindings={"settled key": "acct existing", "minted card": "new"},
            account_metadata={
                "minted card": {
                    "account_name": "Owner's Card",
                    "last_four": "1212",
                }
            },
        ),
        channel="tabular",
    )

    assert len(actions) == 2
    approve_command = actions[0].split(": ", 1)[1]
    native_command = actions[1].split(": ", 1)[1]
    approve_tokens = shlex.split(approve_command)
    native_tokens = shlex.split(native_command)

    for command, tokens in (
        (approve_command, approve_tokens),
        (native_command, native_tokens),
    ):
        assert tokens[:4] == ["moneybin", "import", "confirm", "Owner's card.csv"]
        assert "--accept" not in tokens
        assert "--no-save-format" in tokens
        assert tokens[tokens.index("--account") + 1] == "acct explicit"
        assert tokens[tokens.index("--new-account") + 1] == "Owner's Card"
        assert tokens[tokens.index("--mapping") + 1] == "description=Merchant Name"
        assert {
            tokens[i + 1] for i, arg in enumerate(tokens) if arg == "--account-binding"
        } == {"settled key=acct existing", "minted card=new"}
        assert {
            tokens[i + 1] for i, arg in enumerate(tokens) if arg == "--account-meta"
        } == {
            "minted card:account_name=Owner's Card",
            "minted card:last_four=1212",
        }
        assert "human_sign_confirmation" not in command

    assert "--confirm-sign" in approve_tokens
    assert "--sign" not in approve_tokens
    assert "--confirm-sign" not in native_tokens
    assert native_tokens[native_tokens.index("--sign") + 1] == "negative_is_expense"


def test_tabular_read_options_cli_args_serializes_each_set_field() -> None:
    """``cli_args`` emits every set field's flag and value, in order."""
    from moneybin.services.import_confirmation import TabularReadOptions

    opts = TabularReadOptions(
        format_name="chase_credit",
        date_format="%Y%m%d",
        number_format="european",
        sheet="Transactions",
        delimiter=";",
        encoding="latin-1",
    )

    assert opts.cli_args() == [
        "--format",
        "chase_credit",
        "--date-format",
        "%Y%m%d",
        "--number-format",
        "european",
        "--sheet",
        "Transactions",
        "--delimiter",
        ";",
        "--encoding",
        "latin-1",
    ]


def test_tabular_read_options_cli_args_serializes_the_limit_overrides() -> None:
    """The two limit overrides serialize as bare flags, after the valued ones.

    They are read options like the rest: a file over the size or row threshold
    reaches a confirmation only because the caller lifted the limit, so a retry
    that omits the flag is refused in the read rather than reaching the
    confirmation it was printed to resolve.
    """
    from moneybin.services.import_confirmation import TabularReadOptions

    opts = TabularReadOptions(
        date_format="%Y%m%d",
        no_row_limit=True,
        no_size_limit=True,
    )

    assert opts.cli_args() == [
        "--date-format",
        "%Y%m%d",
        "--no-row-limit",
        "--no-size-limit",
    ]


def test_tabular_read_options_cli_args_omits_unlifted_limits() -> None:
    """A limit left in place contributes no flag — a bare False is not a value."""
    from moneybin.services.import_confirmation import TabularReadOptions

    assert TabularReadOptions(no_row_limit=True).cli_args() == ["--no-row-limit"]
    assert TabularReadOptions(no_size_limit=True).cli_args() == ["--no-size-limit"]
    assert TabularReadOptions().cli_args() == []


def test_tabular_read_options_cli_args_omits_unset_fields() -> None:
    """An unset field contributes neither its flag nor a placeholder value."""
    from moneybin.services.import_confirmation import TabularReadOptions

    opts = TabularReadOptions(date_format="%Y%m%d")

    assert opts.cli_args() == ["--date-format", "%Y%m%d"]


def test_tabular_read_options_serializes_one_set_for_every_command() -> None:
    """There is no per-command subset: all three accept all six options.

    `import preview` gained `--date-format`/`--number-format` so that the
    command MoneyBin prints reads the file the same way as the import it
    previews. One serialization, no caller deciding what to omit.
    """
    from moneybin.services.import_confirmation import TabularReadOptions

    opts = TabularReadOptions(
        format_name="chase_credit",
        date_format="%Y%m%d",
        number_format="european",
        sheet="Transactions",
    )

    assert opts.cli_args() == [
        "--format",
        "chase_credit",
        "--date-format",
        "%Y%m%d",
        "--number-format",
        "european",
        "--sheet",
        "Transactions",
    ]


def test_tabular_read_options_fragment_is_empty_when_nothing_is_set() -> None:
    """No leading space is introduced when every field is unset."""
    from moneybin.services.import_confirmation import TabularReadOptions

    assert TabularReadOptions().cli_fragment() == ""


def test_tabular_read_options_fragment_leads_with_one_space_when_set() -> None:
    """The fragment splices into a sentence with exactly one leading space."""
    from moneybin.services.import_confirmation import TabularReadOptions

    fragment = TabularReadOptions(date_format="%Y%m%d").cli_fragment()

    assert fragment == " --date-format %Y%m%d"
    line = f"moneybin import confirm foo.csv --accept{fragment}"
    assert "  " not in line


def test_tabular_read_options_fragment_quotes_a_value_with_a_space() -> None:
    """A value containing whitespace is shell-quoted so the line stays runnable."""
    from moneybin.services.import_confirmation import TabularReadOptions

    fragment = TabularReadOptions(sheet="My Transactions").cli_fragment()

    assert fragment == " --sheet 'My Transactions'"


class TestImportFilesConfirmFlow:
    """Verify --confirm / --mapping flags on `import files`."""

    def test_preparation_unreadable_date_uses_existing_recovery_without_writes(
        self, db: Database, mocker: Any, tmp_path: Path
    ) -> None:
        from collections.abc import Generator
        from contextlib import contextmanager

        from moneybin.services.import_service import ImportService

        path = tmp_path / "statement.csv"
        path.write_text(
            "Date,Amount,Description,Unrecognized\n2026-01-01,-2,Example,pending\n"
        )

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        prepared = mocker.spy(ImportService, "prepare_tabular_import")
        imported = mocker.spy(ImportService, "import_file")
        answers = iter(["edit", "transaction_date", "column:Unrecognized", "confirm"])

        def choose(*args: Any, **kwargs: Any) -> str:
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            row = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert row is not None and row[0] == 0
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(app, ["files", str(path), "--no-refresh"])
        assert result.exit_code == 1, result.output
        assert isinstance(result.exception, SystemExit), repr(result.exception)
        assert prepared.spy_return.confirmation.reason == "unreadable_date"
        assert "--date-format" in result.output
        assert "moneybin import preview" in result.output
        assert "Traceback" not in result.output
        assert imported.call_count == 1
        for query in (
            "SELECT count(*) FROM raw.tabular_transactions",
            "SELECT count(*) FROM app.import_log",
            "SELECT count(*) FROM app.account_links",
            "SELECT count(*) FROM app.tabular_formats",
        ):
            row = db.conn.execute(query).fetchone()
            assert row is not None and row[0] == 0

    @pytest.mark.parametrize("saved_excel_format", [False, True])
    def test_prepared_import_keeps_explicit_nondefault_worksheet(
        self, db: Database, mocker: Any, tmp_path: Path, saved_excel_format: bool
    ) -> None:
        from collections.abc import Generator
        from contextlib import contextmanager

        import openpyxl

        path = tmp_path / ("workbook.csv" if saved_excel_format else "workbook.xlsx")
        book = openpyxl.Workbook()
        first = book.active
        assert first is not None
        first.title = "Default"
        second = book.create_sheet("Selected worksheet")
        for sheet, description in [(first, "Default row"), (second, "Selected row")]:
            sheet.append(["Date", "Amount", "Description"])
            sheet.append(["2026-01-01", "-2", description])
        book.save(path)
        if saved_excel_format:
            from moneybin.config import get_settings
            from moneybin.extractors.tabular.formats import (
                TabularFormat,
                save_format_to_db,
            )

            save_format_to_db(
                db,
                TabularFormat(
                    name="selected_excel",
                    institution_name="Test",
                    file_type="excel",
                    sheet="Selected worksheet",
                    header_signature=["Date", "Amount", "Description"],
                    field_mapping={
                        "transaction_date": "Date",
                        "amount": "Amount",
                        "description": "Description",
                    },
                    sign_convention="negative_is_expense",
                    date_format="%Y-%m-%d",
                ),
                actor="test",
            )
            settings = get_settings()
            tabular = settings.providers.tabular.model_copy(
                update={"text_size_limit_mb": 0, "binary_size_limit_mb": 1}
            )
            mocker.patch(
                "moneybin.config.get_settings",
                return_value=settings.model_copy(
                    update={
                        "providers": settings.providers.model_copy(
                            update={"tabular": tabular}
                        )
                    }
                ),
            )
            assert 0 < path.stat().st_size < 1024 * 1024

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        from moneybin.extractors.tabular import readers

        read = mocker.spy(readers, "read_file")
        observed: list[str] = []

        def choose(*args: Any, **kwargs: Any) -> str:
            observed.append(kwargs["flag"])
            row = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert row is not None and row[0] == 0
            return "accept" if kwargs["flag"] == "mapping review" else "confirm"

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app,
            [
                "files",
                str(path),
                *(["--format", "selected_excel"] if saved_excel_format else []),
                "--sheet",
                "Selected worksheet",
                "--no-refresh",
                "--new-account",
                "test",
                "--account-binding",
                "test=new",
            ],
        )
        assert result.exit_code == 0, result.output
        assert observed == (
            [] if saved_excel_format else ["mapping review", "import confirmation"]
        )
        # Once to detect the layout, once to replay the reviewed plan.
        assert read.call_count <= 2
        assert db.conn.execute(
            "SELECT description FROM raw.tabular_transactions"
        ).fetchall() == [("Selected row",)]

    @pytest.mark.parametrize("suffix", [".txt", ".dat"])
    def test_generic_ofx_source_does_not_use_tabular_snapshot(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        suffix: str,
    ) -> None:
        path = tmp_path / f"statement{suffix}"
        path.write_text("OFXHEADER:100\nDATA:OFXSGML\n<OFX></OFX>")
        snapshot = mocker.patch(
            "moneybin.services.tabular_preparation.read_tabular_source"
        )
        result = runner.invoke(app, ["files", str(path), "--no-refresh"])
        assert result.exit_code == 0, result.output
        snapshot.assert_not_called()
        assert mock_import_file.call_args.kwargs["source_bytes"] is None

    @pytest.mark.parametrize(
        "scenario", ["ofx_dat", "unsupported", "missing", "permission"]
    )
    def test_preview_optional_omission_preserves_channel_and_read_refusals(
        self,
        mocker: Any,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        scenario: str,
    ) -> None:
        suffix = (
            ".dat"
            if scenario in {"ofx_dat", "permission"}
            else ".bin"
            if scenario == "unsupported"
            else ".csv"
        )
        path = tmp_path / f"statement{suffix}"
        if scenario != "missing":
            path.write_text(
                "OFXHEADER:100\nDATA:OFXSGML\n<OFX></OFX>"
                if scenario == "ofx_dat"
                else "Date,Amount,Description\n2026-01-01,-2,Example\n"
            )
        if scenario == "permission":
            mocker.patch(
                "moneybin.services.import_service.detect_import_file_type",
                side_effect=PermissionError("denied"),
            )
        read = mocker.patch("moneybin.extractors.tabular.readers.read_file")
        result = runner.invoke(app, ["preview", str(path), "--omit-field", "status"])
        assert result.exit_code != 0
        read.assert_not_called()
        if scenario == "ofx_dat":
            assert "requires a tabular file" in result.output
        elif scenario == "unsupported":
            assert "Unsupported file type" in result.output
        elif scenario == "missing":
            assert "File not found" in result.output
        else:
            assert "denied" in result.output or "Permission" in result.output

    @pytest.mark.parametrize("suffix", [".tab", ".pq", ".arrow", ".ipc", ".dat"])
    def test_tabular_alias_snapshot_binds_mapping_review(
        self, db: Database, mocker: Any, tmp_path: Path, suffix: str
    ) -> None:
        from collections.abc import Generator
        from contextlib import contextmanager

        import polars as pl

        path = tmp_path / f"statement{suffix}"

        def write(description: str) -> None:
            frame = pl.DataFrame({
                "Date": ["2026-01-01"],
                "Amount": ["-2"],
                "Description": [description],
                "State": ["WA"],
            })
            if suffix == ".pq":
                frame.write_parquet(path)
            elif suffix in {".arrow", ".ipc"}:
                frame.write_ipc(path)
            else:
                frame.write_csv(path, separator="\t" if suffix == ".tab" else ",")

        write("Example")

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        mapping_answers = iter(["edit", "remove:status", "confirm"])
        observed: list[str] = []

        def choose(*args: Any, **kwargs: Any) -> str:
            observed.append(kwargs["flag"])
            if kwargs["flag"] == "import confirmation":
                return "confirm"
            answer = next(mapping_answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            if kwargs["flag"] == "mapping confirmation":
                write("Changed")
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app,
            [
                "files",
                str(path),
                "--no-refresh",
                "--new-account",
                "test",
                "--account-binding",
                "test=new",
            ],
        )
        assert "mapping confirmation" in observed, result.output
        assert result.exit_code == 1, result.output
        assert "file changed after review" in result.output
        for query in (
            "SELECT count(*) FROM raw.tabular_transactions",
            "SELECT count(*) FROM app.import_log",
            "SELECT count(*) FROM app.account_links",
        ):
            row = db.conn.execute(query).fetchone()
            assert row is not None and row[0] == 0

    @pytest.mark.parametrize(
        "suffix",
        [
            ".csv",
            ".tsv",
            ".tab",
            ".txt",
            ".dat",
            ".xlsx",
            ".parquet",
            ".pq",
            ".feather",
            ".arrow",
            ".ipc",
        ],
    )
    def test_preview_optional_omission_supports_tabular_aliases(
        self, mock_db: MagicMock, tmp_path: Path, suffix: str
    ) -> None:
        import polars as pl

        path = tmp_path / f"statement{suffix}"
        frame = pl.DataFrame({
            "Date": ["2026-01-01"],
            "Amount": ["-2"],
            "Description": ["Example"],
            "State": ["WA"],
        })
        if suffix in {".parquet", ".pq"}:
            frame.write_parquet(path)
        elif suffix in {".feather", ".arrow", ".ipc"}:
            frame.write_ipc(path)
        elif suffix == ".xlsx":
            import openpyxl

            book = openpyxl.Workbook()
            sheet = book.active
            assert sheet is not None
            sheet.append(frame.columns)
            sheet.append(frame.row(0))
            book.save(path)
        else:
            frame.write_csv(path, separator="\t" if suffix in {".tab", ".tsv"} else ",")
        result = runner.invoke(app, ["preview", str(path), "--omit-field", "status"])
        assert result.exit_code == 0, result.output
        assert "transaction_date" in result.output
        assert "status" not in result.output

    def test_bridge_confirmation_refuses_optional_omissions(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        path = tmp_path / "statement.pdf"
        path.write_text("synthetic")
        bridge = tmp_path / "bridge.json"
        bridge.write_text("{}")
        apply_bridge = mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response"
        )
        result = runner.invoke(
            app,
            [
                "confirm",
                str(path),
                "--bridge-response",
                str(bridge),
                "--confirm",
                "--omit-field",
                "status",
            ],
        )
        apply_bridge.assert_not_called()
        assert result.exit_code == 2, result.output
        assert "cannot be combined" in result.output

    @pytest.mark.parametrize(
        "decision",
        [
            "confirm",
            "cancel_sign",
            "cancel_account",
            "cancel_final",
            "source_changed",
            "mapping_changed",
            "account_changed",
        ],
    )
    def test_complete_interactive_review_keeps_one_exact_prepared_decision(
        self, db: Database, mocker: Any, tmp_path: Path, decision: str
    ) -> None:
        from collections.abc import Generator
        from contextlib import contextmanager

        from moneybin.extractors.tabular.formats import load_formats_from_db
        from tests.moneybin.db_helpers import name_account

        if decision == "account_changed":
            from tests.moneybin.db_helpers import create_core_tables, link_dim_accounts

            create_core_tables(db)
            db.conn.execute(
                "INSERT INTO core.dim_accounts (account_id, account_name) VALUES ('existing1234', 'Existing account')"
            )
            link_dim_accounts(db)

        path = tmp_path / "geography.csv"
        path.write_text(
            "Date,Transaction Credit,Description,State\n2026-01-01,-2,Example,WA\n"
        )

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        mapping_answers = iter(["edit", "remove:status", "confirm"])
        observed: list[str] = []

        def choose(*args: Any, **kwargs: Any) -> str:
            row = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert row is not None and row[0] == 0
            flag = kwargs["flag"]
            for query in (
                "SELECT count(*) FROM app.account_links WHERE source_type <> 'seed'",
                "SELECT count(*) FROM app.import_log",
            ):
                row = db.conn.execute(query).fetchone()
                assert row is not None and row[0] == 0
            observed.append(flag)
            if flag in {"mapping review", "destination field", "mapping confirmation"}:
                answer = next(mapping_answers)
                if flag == "mapping confirmation" and decision == "mapping_changed":
                    path.write_text(path.read_text().replace("Example", "Changed"))
            elif flag == "sign convention":
                answer = "cancel" if decision == "cancel_sign" else "negative_is_income"
            elif flag == "--account-binding":
                answer = (
                    "cancel"
                    if decision == "cancel_account"
                    else "existing1234"
                    if decision == "account_changed"
                    else "new"
                )
            else:
                assert flag == "import confirmation"
                if decision == "source_changed":
                    path.write_text(path.read_text().replace("Example", "Changed"))
                if decision == "account_changed":
                    db.conn.execute(
                        "DELETE FROM app.account_links WHERE account_id = 'existing1234'"
                    )
                answer = "cancel" if decision == "cancel_final" else "confirm"
            assert answer in [choice.value for choice in kwargs["choices"]]
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        name_account(db, "taken1234567", "Existing")
        result = runner.invoke(
            app, ["files", str(path), "--no-refresh"], input="Existing\nRoad Trips\n"
        )
        required_stage = {
            "cancel_sign": "sign convention",
            "cancel_account": "--account-binding",
            "cancel_final": "import confirmation",
            "source_changed": "import confirmation",
            "confirm": "import confirmation",
            "mapping_changed": "mapping confirmation",
            "account_changed": "import confirmation",
        }[decision]
        assert required_stage in observed, result.output
        assert result.exit_code == (0 if decision == "confirm" else 1), result.output
        if decision in {"source_changed", "mapping_changed"}:
            assert "file changed after review" in result.output
        if decision == "account_changed":
            assert "You gave 'existing1234'" in result.stderr
        rows = db.conn.execute("SELECT status FROM raw.tabular_transactions").fetchall()
        formats = load_formats_from_db(db)
        if decision == "confirm":
            assert rows == [(None,)]
            assert "status" not in next(iter(formats.values())).field_mapping
            # The taken name was asked about again; the second answer is settled.
            assert "already an account" in result.output
            assert db.conn.execute(
                "SELECT account_name FROM app.account_names WHERE is_current ORDER BY 1"
            ).fetchall() == [("Existing",), ("Road Trips",)]
            assert db.conn.execute(
                "SELECT COUNT(*) FROM app.account_name_reviews"
            ).fetchone() == (0,)
            assert next(iter(formats.values())).sign_convention == "negative_is_income"
            assert observed[-3:] == [
                "sign convention",
                "--account-binding",
                "import confirmation",
            ]
            from moneybin.services.import_service import ImportService

            fmt = next(iter(formats.values()))
            replay = ImportService(db).import_file(
                path, ImportRequest(format_name=fmt.name, force=True), refresh=False
            )
            assert (
                replay.field_mapping is not None
                and "status" not in replay.field_mapping
            )
            assert all(
                row[0] is None
                for row in db.conn.execute(
                    "SELECT status FROM raw.tabular_transactions"
                ).fetchall()
            )
        else:
            assert rows == []
            assert formats == {}

    @pytest.mark.parametrize("gate", ["sign", "account"])
    def test_optional_omission_survives_fresh_recovery_command(
        self, db: Database, mocker: Any, tmp_path: Path, gate: str
    ) -> None:
        import shlex
        from collections.abc import Generator
        from contextlib import contextmanager

        from moneybin.cli.commands import import_cmd
        from moneybin.extractors.tabular.formats import load_formats_from_db

        path = tmp_path / "geography.csv"
        amount_header = "Transaction Credit" if gate == "sign" else "Amount"
        path.write_text(
            f"Date,{amount_header},Description,State\n2026-01-01,-2,Example,WA\n"
        )

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=4000,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        answers = iter(["edit", "remove:status", "confirm"])

        def choose(*args: Any, **kwargs: Any) -> str:
            row = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert row is not None and row[0] == 0
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            if answer == "confirm":
                # Exercise the serializable recovery contract when the caller
                # cannot continue prompting in this process.
                cast(Any, import_cmd.get_terminal_policy()).interactive = False
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        helper = (
            "_sign_recovery_commands" if gate == "sign" else "_account_recovery_command"
        )
        recovery = mocker.spy(import_cmd, helper)
        args = ["files", str(path), "--no-refresh"]
        if gate == "sign":
            args.extend(["--new-account", "test", "--account-binding", "test=new"])
        first = runner.invoke(app, args)
        assert first.exit_code == 1, first.output
        assert recovery.call_count >= 1, first.output
        command = recovery.spy_return
        if gate == "sign":
            command = command[0].split(": ", 1)[1]
        command = command.replace("<account|new>", "new")
        retry = shlex.split(command)
        assert retry[:2] == ["moneybin", "import"]
        second = runner.invoke(app, retry[2:])
        assert second.exit_code == 0, second.output
        rows = db.conn.execute("SELECT status FROM raw.tabular_transactions").fetchall()
        assert rows == [(None,)]
        formats = load_formats_from_db(db)
        assert len(formats) == 1
        assert "status" not in next(iter(formats.values())).field_mapping

    @pytest.mark.parametrize(
        "decision",
        ["confirm", "cancel", "restore", "move", "move_restore", "move_cancel"],
    )
    def test_interactive_optional_omission_persists_and_replays(
        self,
        db: Database,
        mocker: Any,
        tmp_path: Path,
        decision: str,
    ) -> None:
        from collections.abc import Generator
        from contextlib import contextmanager

        from moneybin.extractors.tabular.formats import load_formats_from_db
        from moneybin.services.import_service import ImportService

        path = tmp_path / "geography.csv"
        moving = decision.startswith("move")
        path.write_text(
            "Date,Amount,Description,State,Memo\n2026-01-01,-2,Example,WA,Reviewed\n"
            if moving
            else "Date,Amount,Description,State\n2026-01-01,-2,Example,WA\n"
        )

        @contextmanager
        def connect(**kwargs: Any) -> Generator[Database, None, None]:
            yield db

        mocker.patch("moneybin.database.get_database", side_effect=connect)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db",
            return_value=MagicMock(),
        )
        answers = iter([
            "edit",
            *(
                [
                    "description",
                    "column:State",
                    "reassign",
                    "edit",
                    "description",
                    "column:Memo",
                    "reassign",
                ]
                if moving
                else ["remove:status"]
            ),
            *(
                ["edit", "status", "column:State"]
                if decision in {"restore", "move_restore"}
                else []
            ),
            "cancel" if decision in {"cancel", "move_cancel"} else "confirm",
        ])

        def choose(*args: Any, **kwargs: Any) -> str:
            count = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert count is not None and count[0] == 0
            if kwargs["flag"] == "import confirmation":
                assert "confirm" in [choice.value for choice in kwargs["choices"]]
                return "confirm"
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            if kwargs["flag"] == "destination field":
                assert not {
                    "remove:transaction_date",
                    "remove:description",
                    "remove:amount",
                    "remove:debit_amount",
                    "remove:credit_amount",
                }.intersection(choice.value for choice in kwargs["choices"])
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app,
            [
                "files",
                str(path),
                "--no-refresh",
                "--new-account",
                "test",
                "--account-binding",
                "test=new",
            ],
        )
        cancelled = decision in {"cancel", "move_cancel"}
        restored = decision in {"restore", "move_restore"}
        assert result.exit_code == (1 if cancelled else 0), result.output
        saved = load_formats_from_db(db)
        if cancelled:
            assert saved == {}
            count = db.conn.execute(
                "SELECT count(*) FROM raw.tabular_transactions"
            ).fetchone()
            assert count is not None and count[0] == 0
            return
        assert len(saved) == 1
        fmt = next(iter(saved.values()))
        assert ("status" in fmt.field_mapping) is restored
        if moving:
            assert fmt.field_mapping["description"] == "Memo"
            assert "memo" not in fmt.field_mapping
        assert "State" in fmt.header_signature
        rows = db.conn.execute(
            "SELECT source_account_key, status FROM raw.tabular_transactions"
        ).fetchall()
        assert len(rows) == 1
        assert rows[0][1] == ("WA" if restored else None)
        linked = db.conn.execute(
            "SELECT account_id FROM app.account_links WHERE status = 'accepted' "
            "AND ref_kind = 'source_native' AND ref_value = ?",
            [rows[0][0]],
        ).fetchone()
        assert linked is not None
        replay = ImportService(db).import_file(
            path,
            ImportRequest(format_name=fmt.name, account=linked[0], force=True),
            refresh=False,
        )
        assert replay.field_mapping is not None
        assert ("status" in replay.field_mapping) is restored
        assert ("status" in load_formats_from_db(db)[fmt.name].field_mapping) is (
            restored
        )

    def test_source_reassignment_preview_retains_original_source_samples(
        self, mocker: Any, capsys: Any
    ) -> None:
        from moneybin.cli.commands.import_cmd import (
            _review_import_mapping,  # pyright: ignore[reportPrivateUsage]  # reviewed sample provenance
        )

        outcome = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
            }
        ).outcome
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(interactive=True),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=[
                "edit",
                "memo",
                "column:Memo",
                "reassign",
                "description",
                "column:Notes",
                "confirm",
            ],
        )
        reviewed = _review_import_mapping(outcome)
        assert reviewed is not None
        assert reviewed["memo"] == "Memo"
        corrected_preview = capsys.readouterr().out.split("Corrected column mapping:")[
            -1
        ]
        assert "memo ← Memo  (e.g. Coffee, Paycheck)" in corrected_preview

    def test_interactive_invalid_nonlow_overrides_offer_edit_instead_of_accept(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A complete detected layout still needs editing when an override is invalid."""
        import polars as pl

        from moneybin.extractors.tabular.column_mapper import (
            collect_field_samples,
            map_columns,
        )
        from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
        from moneybin.services.import_confirmation import (
            Override,
            Resolved,
            resolve_or_confirm,
            tabular_required_fields,
        )

        frame = pl.DataFrame({
            "Date": ["2026-01-01"],
            "Amount": ["-1"],
            "Description": ["Example"],
            "Notes": ["Other"],
            "Total": ["-2"],
        })
        overrides = {"amount": "Total", "descrption": "Notes"}

        def resolve(mapping: dict[str, str]) -> Resolved | ConfirmationRequired:
            detected = map_columns(frame, overrides=mapping)
            return resolve_or_confirm(
                channel="tabular",
                confidence=detected.to_confidence(t_high=0.9, t_med=0.7),
                proposed=ProposedMapping(
                    detected.field_mapping,
                    collect_field_samples(frame, detected.field_mapping),
                    tuple(detected.unmapped_columns),
                ),
                available_columns=frame.columns,
                required_fields=tabular_required_fields(
                    proposed_keys=set(detected.field_mapping),
                    override_keys=set(mapping),
                ),
                signal=Override(mapping),
                self_accept_enabled=False,
                actor_kind="human",
                valid_destinations=tuple(FIELD_ALIASES),
            )

        assert isinstance(resolve({"amount": "Total"}), Resolved)
        refused = resolve(overrides)
        assert isinstance(refused, ConfirmationRequired)
        assert refused.reason == "validation_failure"
        assert refused.confidence.tier != "low"
        mock_import_file.side_effect = ImportConfirmationRequiredError(refused)
        file_path = tmp_path / "statement.csv"
        file_path.write_text(frame.write_csv())
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )

        def choose(*args: Any, **kwargs: Any) -> str:
            assert kwargs["flag"] == "mapping review"
            assert [choice.value for choice in kwargs["choices"]] == ["edit", "cancel"]
            return "cancel"

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app,
            [
                "files",
                str(file_path),
                "--mapping",
                "amount=Total",
                "--mapping",
                "descrption=Notes",
                "--no-refresh",
            ],
        )
        assert result.exit_code == 1, result.output
        assert mock_import_file.call_count == 1
        assert sent_options(mock_import_file.call_args)["overrides"] == overrides
        assert "Accept proposed mapping" not in result.output

    @pytest.mark.parametrize(
        "scenario", ["cancel_move", "required_owner", "amount_alias"]
    )
    def test_interactive_source_move_retains_mapping_gates(
        self,
        mocker: Any,
        scenario: str,
    ) -> None:
        from moneybin.cli.commands.import_cmd import (
            _review_import_mapping,  # pyright: ignore[reportPrivateUsage]  # interactive mapping contract
        )

        mapping = {
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "Memo",
        }
        if scenario == "cancel_move":
            mapping["memo"] = "Notes"
        outcome = _make_confirmation_error(
            field_mapping=mapping, unmapped=("Credit",)
        ).outcome
        answers = {
            "cancel_move": ["edit", "description", "column:Notes", "cancel"],
            "required_owner": [
                "edit",
                "description",
                "column:Amount",
                "reassign",
                "cancel",
            ],
            "amount_alias": [
                "edit",
                "debit_amount",
                "column:Amount",
                "credit_amount",
                "column:Credit",
                "confirm",
            ],
        }
        selected = iter(answers[scenario])

        def choose(*args: Any, **kwargs: Any) -> str:
            answer = next(selected)
            assert answer in [choice.value for choice in kwargs["choices"]]
            if scenario == "cancel_move" and answer == "cancel":
                assert kwargs["flag"] == "source reassignment"
            if scenario == "required_owner" and answer == "cancel":
                assert kwargs["flag"] == "destination field"
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(interactive=True),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        reviewed = _review_import_mapping(outcome)
        if scenario == "amount_alias":
            assert reviewed == {
                "transaction_date": "Date",
                "description": "Memo",
                "debit_amount": "Amount",
                "credit_amount": "Credit",
            }
        else:
            assert reviewed is None
        assert isinstance(outcome.proposed, ProposedMapping)
        assert outcome.proposed.field_mapping == mapping

    @pytest.mark.parametrize("scenario", ["claimed_source", "exact_whitespace"])
    def test_interactive_mapping_retries_the_exact_exclusive_source_selection(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        scenario: str,
    ) -> None:
        import polars as pl

        from moneybin.extractors.tabular.column_mapper import (
            collect_field_samples,
            map_columns,
        )
        from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
        from moneybin.services.import_confirmation import (
            Override,
            Resolved,
            resolve_or_confirm,
            tabular_required_fields,
        )

        columns = {
            "Date": ["2026-01-01"],
            "Amount": ["-1"],
            "Memo": ["Example"],
            "Notes": ["Other"],
            "Total": ["-2"],
        }
        if scenario == "exact_whitespace":
            columns[" Notes "] = ["Pick"]
        frame = pl.DataFrame(columns)
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text(frame.write_csv())
        selected_source = "Memo" if scenario == "claimed_source" else " Notes "
        from moneybin.services.import_service import ImportService

        preparation = mocker.spy(ImportService, "prepare_tabular_import")
        expected_mapping = {
            "transaction_date": "Date",
            "amount": "Total",
            "description": selected_source,
        }
        if scenario == "exact_whitespace":
            expected_mapping["memo"] = "Memo"

        def import_file(
            _path: Path, request: ImportRequest, **kwargs: Any
        ) -> ImportResult:
            plan = kwargs.get("reviewed_plan")
            if plan is not None:
                assert request.overrides is None
                assert kwargs["source_bytes"] == csv_file.read_bytes()
                resolved = Resolved(plan.field_mapping, None, False)
            else:
                resolved = None
            overrides = request.overrides
            if resolved is None:
                assert overrides is not None
                detected = map_columns(frame, overrides=overrides)
                proposed = ProposedMapping(
                    detected.field_mapping,
                    collect_field_samples(frame, detected.field_mapping),
                    tuple(detected.unmapped_columns),
                )
                resolved = resolve_or_confirm(
                    channel="tabular",
                    confidence=detected.to_confidence(t_high=0.9, t_med=0.7),
                    proposed=proposed,
                    available_columns=frame.columns,
                    required_fields=tabular_required_fields(
                        proposed_keys=set(proposed.field_mapping),
                        override_keys=set(overrides),
                    ),
                    signal=Override(overrides),
                    self_accept_enabled=False,
                    actor_kind="human",
                    valid_destinations=tuple(FIELD_ALIASES),
                )
            if isinstance(resolved, ConfirmationRequired):
                assert mock_import_file.call_count == 1
                assert resolved.reason == "validation_failure"
                raise ImportConfirmationRequiredError(resolved)
            assert isinstance(resolved, Resolved)
            assert plan is not None
            assert plan.field_mapping["description"] == selected_source
            assert request.save_format is True
            assert resolved.field_mapping == expected_mapping
            assert len(set(resolved.field_mapping.values())) == len(
                resolved.field_mapping
            )
            return _make_import_result(field_mapping=resolved.field_mapping)

        mock_import_file.side_effect = import_file
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        answers = iter([
            "edit",
            "description",
            f"column:{selected_source}",
            *(["reassign"] if scenario == "claimed_source" else []),
            "confirm",
        ])

        def choose(*args: Any, **kwargs: Any) -> str:
            if kwargs["flag"] == "import confirmation":
                assert "confirm" in [choice.value for choice in kwargs["choices"]]
                return "confirm"
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            assert mock_import_file.call_count == 1
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app, ["files", str(csv_file), "--mapping", "amount=Total", "--no-refresh"]
        )
        assert result.exit_code == 0, result.output
        if scenario == "claimed_source":
            assert sent_options(preparation.call_args)["omitted_fields"] == frozenset({
                "memo"
            })
        assert mock_import_file.call_count == 2

    @pytest.mark.parametrize(
        "cancel_invalid,replace_invalid", [(False, True), (False, False), (True, False)]
    )
    def test_interactive_mapping_explicitly_removes_invalid_destination(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        cancel_invalid: bool,
        replace_invalid: bool,
    ) -> None:
        """The real detector/validator refusal is repairable without losing valid edits."""
        import polars as pl

        from moneybin.extractors.tabular.column_mapper import (
            collect_field_samples,
            map_columns,
        )
        from moneybin.extractors.tabular.field_aliases import FIELD_ALIASES
        from moneybin.services.import_confirmation import (
            Override,
            Resolved,
            resolve_or_confirm,
            tabular_required_fields,
        )

        csv_file = tmp_path / "test.csv"
        csv_file.write_text(
            "Date,Amount,Memo,Notes,Total\n2025-01-01,-50,Coffee,Shop,-60\n"
        )
        frame = pl.DataFrame({
            "Date": ["2025-01-01"],
            "Amount": ["-50"],
            "Memo": ["Coffee"],
            "Notes": ["Shop"],
            "Total": ["-60"],
        })
        refusals: list[ConfirmationRequired] = []

        def import_file(
            _path: Path, request: ImportRequest, **kwargs: Any
        ) -> ImportResult:
            plan = kwargs.get("reviewed_plan")
            if plan is not None:
                assert request.overrides is None
                assert kwargs["source_bytes"] == csv_file.read_bytes()
                resolved = Resolved(plan.field_mapping, None, False)
            else:
                resolved = None
            overrides = request.overrides
            if resolved is None:
                assert overrides is not None
                detected = map_columns(frame, overrides=overrides)
                proposed = ProposedMapping(
                    detected.field_mapping,
                    collect_field_samples(frame, detected.field_mapping),
                    tuple(detected.unmapped_columns),
                )
                resolved = resolve_or_confirm(
                    channel="tabular",
                    confidence=detected.to_confidence(t_high=0.9, t_med=0.7),
                    proposed=proposed,
                    available_columns=frame.columns,
                    required_fields=tabular_required_fields(
                        proposed_keys=set(proposed.field_mapping),
                        override_keys=set(overrides),
                    ),
                    signal=Override(overrides),
                    self_accept_enabled=False,
                    actor_kind="human",
                    valid_destinations=tuple(FIELD_ALIASES),
                )
            if isinstance(resolved, ConfirmationRequired):
                assert resolved.reason == "validation_failure"
                assert isinstance(resolved.proposed, ProposedMapping)
                assert resolved.proposed.field_mapping["descrption"] == "Notes"
                refusals.append(resolved)
                raise ImportConfirmationRequiredError(resolved)
            assert isinstance(resolved, Resolved)
            assert resolved.field_mapping == {
                "transaction_date": "Date",
                "amount": "Total",
                "description": "Notes" if replace_invalid else "Memo",
                # Notes is a memo alias once removing the typo frees that column.
                "memo": "Memo" if replace_invalid else "Notes",
            }
            return _make_import_result(field_mapping=resolved.field_mapping)

        mock_import_file.side_effect = import_file
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        answers = iter(
            ["edit", "cancel"]
            if cancel_invalid
            else [
                "edit",
                "remove:descrption",
                *(["description", "column:Notes"] if replace_invalid else []),
                "confirm",
            ]
        )

        def choose(*args: Any, **kwargs: Any) -> str:
            if kwargs["flag"] == "import confirmation":
                assert "confirm" in [choice.value for choice in kwargs["choices"]]
                return "confirm"
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            assert mock_import_file.call_count == 1
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--mapping",
                "descrption=Notes",
                "--mapping",
                "amount=Total",
                *([] if replace_invalid else ["--mapping", "description=Memo"]),
                "--no-refresh",
            ],
        )
        assert result.exit_code == (1 if cancel_invalid else 0), result.output
        assert mock_import_file.call_count == (1 if cancel_invalid else 2)
        assert len(refusals) == 1
        assert isinstance(refusals[0].proposed, ProposedMapping)
        assert "descrption" in refusals[0].proposed.field_mapping

    def test_interactive_mapping_preserves_explicit_partial_corrections(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo,Notes\n2025-01-01,-50,Coffee,Shop\n")
        mock_import_file.side_effect = [
            _make_confirmation_error(
                field_mapping={
                    "amount": "Amount",
                    "description": "Memo",
                },
                missing_required=("transaction_date",),
                unmapped=("Date", "Notes"),
            ),
            _make_import_result(),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=[
                "edit",
                "transaction_date",
                "column:Date",
                "confirm",
                "confirm",
            ],
        )
        result = runner.invoke(
            app,
            ["files", str(csv_file), "--mapping", "description=Notes", "--no-refresh"],
        )
        assert result.exit_code == 0, result.output
        assert mock_import_file.call_args.kwargs["reviewed_plan"].field_mapping == {
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "Notes",
            "memo": "Memo",
        }

    def test_interactive_mapping_selects_column_named_cancel(self, mocker: Any) -> None:
        from moneybin.cli.commands.import_cmd import (
            _review_import_mapping,  # pyright: ignore[reportPrivateUsage]  # review behavior
        )

        outcome = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
            },
            unmapped=("cancel",),
        ).outcome
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(interactive=True),
        )
        answers = iter(["edit", "description", "column:cancel", "confirm"])

        def choose(*args: Any, **kwargs: Any) -> str:
            answer = next(answers)
            assert answer in [choice.value for choice in kwargs["choices"]]
            return answer

        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=choose
        )
        assert _review_import_mapping(outcome) == {
            "transaction_date": "Date",
            "amount": "Amount",
            "description": "cancel",
        }

    def test_interactive_mapping_can_change_amount_shape_after_an_edit(
        self,
        mocker: Any,
    ) -> None:
        from moneybin.cli.commands.import_cmd import (
            _review_import_mapping,  # pyright: ignore[reportPrivateUsage]  # in-memory review contract
        )

        outcome = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
            },
            unmapped=("Debit", "Credit"),
        ).outcome
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(interactive=True),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=[
                "edit",
                "amount",
                "Amount",
                "edit",
                "debit_amount",
                "Debit",
                "credit_amount",
                "Credit",
                "confirm",
            ],
        )
        corrected = _review_import_mapping(outcome)
        assert corrected is not None
        assert corrected == {
            "transaction_date": "Date",
            "description": "Memo",
            "debit_amount": "Debit",
            "credit_amount": "Credit",
        }
        from moneybin.services.import_confirmation import (
            Override,
            Resolved,
            resolve_or_confirm,
            tabular_required_fields,
        )

        assert isinstance(outcome.proposed, ProposedMapping)
        resolved = resolve_or_confirm(
            channel="tabular",
            confidence=outcome.confidence,
            proposed=outcome.proposed,
            available_columns=("Date", "Amount", "Memo", "Debit", "Credit"),
            required_fields=tabular_required_fields(
                proposed_keys=set(outcome.proposed.field_mapping),
                override_keys=set(corrected),
            ),
            signal=Override(corrected),
            self_accept_enabled=False,
            actor_kind="human",
        )
        assert isinstance(resolved, Resolved)
        assert resolved.field_mapping == corrected

    @pytest.mark.parametrize("reason", ["sign_convention", "account_confirmation"])
    def test_interactive_mapping_does_not_ratify_later_gates(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        reason: str,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50,Coffee\n")
        gate = _make_confirmation_error(reason=reason)
        mock_import_file.side_effect = [
            _make_confirmation_error(
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Memo",
                }
            ),
            gate,
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        choose = mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=["accept", "confirm"],
        )
        inbox = mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        ).return_value
        result = runner.invoke(app, ["files", str(csv_file), "--no-refresh"])
        assert result.exit_code == 1, result.output
        assert mock_import_file.call_count == 2
        assert choose.call_count == 2
        inbox.archive_confirmed_file.assert_not_called()

    def test_interactive_mapping_replaces_split_shape_at_service_gate(
        self, mocker: Any
    ) -> None:
        from moneybin.cli.commands.import_cmd import (
            _review_import_mapping,  # pyright: ignore[reportPrivateUsage]  # review contract
        )
        from moneybin.services.import_confirmation import (
            Override,
            Resolved,
            resolve_or_confirm,
            tabular_required_fields,
        )

        outcome = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "description": "Memo",
                "debit_amount": "Debit",
                "credit_amount": "Credit",
            },
            unmapped=("Amount",),
        ).outcome
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(interactive=True),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=["edit", "amount", "column:Amount", "confirm"],
        )
        corrected = _review_import_mapping(outcome)
        assert corrected is not None
        assert corrected == {
            "transaction_date": "Date",
            "description": "Memo",
            "amount": "Amount",
        }
        assert isinstance(outcome.proposed, ProposedMapping)
        resolved = resolve_or_confirm(
            channel="tabular",
            confidence=outcome.confidence,
            proposed=outcome.proposed,
            available_columns=("Date", "Amount", "Memo", "Debit", "Credit"),
            required_fields=tabular_required_fields(
                proposed_keys=set(outcome.proposed.field_mapping),
                override_keys=set(corrected),
            ),
            signal=Override(corrected),
            self_accept_enabled=False,
            actor_kind="human",
        )
        assert isinstance(resolved, Resolved)
        assert resolved.field_mapping == {
            "transaction_date": "Date",
            "description": "Memo",
            "amount": "Amount",
        }

    def test_interactive_low_mapping_requires_edit_and_complete_validation(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50,Coffee\n")
        mock_import_file.side_effect = [
            _make_confirmation_error(
                tier="low",
                missing_required=("transaction_date",),
                field_mapping={"amount": "Amount", "description": "Memo"},
                unmapped=("Date",),
            ),
            _make_import_result(),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        choose = mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=[
                "edit",
                "description",
                "Memo",
                "transaction_date",
                "Date",
                "confirm",
                "confirm",
            ],
        )
        result = runner.invoke(app, ["files", str(csv_file), "--no-refresh"])
        assert result.exit_code == 0, result.output
        assert "Mapping needs correction" in result.output
        assert "accept" not in [
            c.value for c in choose.call_args_list[0].kwargs["choices"]
        ]
        assert mock_import_file.call_count == 2
        assert mock_import_file.call_args.kwargs["reviewed_plan"].field_mapping == {
            "amount": "Amount",
            "description": "Memo",
            "transaction_date": "Date",
        }

    def test_interactive_committed_refresh_failure_archives_without_retry(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        from moneybin.services.import_service import ImportRefreshError

        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50,Coffee\n")
        failure = ImportRefreshError(
            "SQLMesh transforms failed",
            transfers_retired=0,
            result=_make_import_result(
                transactions=3, transforms_error="SQLMesh transforms failed"
            ),
        )
        mock_import_file.side_effect = [
            _make_confirmation_error(
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Memo",
                }
            ),
            failure,
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=["accept", "confirm"],
        )
        inbox = mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        ).return_value
        result = runner.invoke(app, ["files", str(csv_file)])
        assert result.exit_code == 1, result.output
        assert "3 rows" in result.output
        assert "refresh failed" in result.output.lower()
        assert mock_import_file.call_count == 2
        inbox.archive_confirmed_file.assert_called_once_with(csv_file)

    @pytest.mark.parametrize(
        "flags,refresh,force",
        [
            ([], True, False),
            (["--no-refresh", "--force"], False, True),
        ],
    )
    def test_interactive_mapping_preserves_execution_options(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        flags: list[str],
        refresh: bool,
        force: bool,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50,Coffee\n")
        mock_import_file.side_effect = [
            _make_confirmation_error(
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Memo",
                }
            ),
            _make_import_result(),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=["accept", "confirm"],
        )
        result = runner.invoke(app, ["files", str(csv_file), *flags])
        assert result.exit_code == 0, result.output
        assert mock_import_file.call_args.kwargs["refresh"] is refresh
        assert sent_options(mock_import_file.call_args)["force"] is force

    def test_yes_skips_the_interactive_mapping_review(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """``--yes`` means "do not ask", so the proposal is printed, not reviewed."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50,Coffee\n")
        mock_import_file.side_effect = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
            }
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        ask = mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=AssertionError("asked despite --yes"),
        )

        result = runner.invoke(app, ["files", str(csv_file), "--yes"])

        assert result.exit_code == 1, result.output
        ask.assert_not_called()
        mock_import_file.assert_called_once()

    @pytest.mark.parametrize(
        "answers", [["edit", "description", "Notes", "confirm"], ["accept"]]
    )
    def test_interactive_mapping_review_completes_import(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        answers: list[str],
    ) -> None:
        """Review supplies a validated mapping through the normal completion path."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo,Notes\n2025-01-01,-50,Coffee,Shop\n")
        mock_import_file.side_effect = [
            _make_confirmation_error(
                field_mapping={
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Memo",
                }
            ),
            _make_import_result(),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=[*answers, "confirm"],
        )
        result = runner.invoke(app, ["files", str(csv_file)])
        assert result.exit_code == 0, result.output
        assert mock_import_file.call_count == 2
        kwargs = sent_options(mock_import_file.call_args)
        assert kwargs["confirm"] is True
        assert kwargs["overrides"] is None
        assert kwargs["source_bytes"] == csv_file.read_bytes()
        if answers[0] == "edit":
            assert kwargs["reviewed_plan"].field_mapping == {
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Notes",
                "memo": "Memo",
            }
            assert "Coffee" not in result.output.split("Corrected column mapping:")[-1]
        else:
            assert kwargs["reviewed_plan"].field_mapping == {
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
                "memo": "Notes",
            }

    @pytest.mark.parametrize(
        "answers",
        [
            ["cancel"],
            ["edit", "cancel"],
            ["edit", "description", "cancel"],
            ["edit", "description", "Notes", "cancel"],
        ],
    )
    def test_interactive_mapping_cancel_never_imports(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
        answers: list[str],
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo,Notes\n2025-01-01,-50,Coffee,Shop\n")
        mock_import_file.side_effect = _make_confirmation_error(
            field_mapping={
                "transaction_date": "Date",
                "amount": "Amount",
                "description": "Memo",
            }
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                width=80,
                height=24,
                output="text",
                page=False,
                style=False,
                color=False,
            ),
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required", side_effect=answers
        )
        result = runner.invoke(app, ["files", str(csv_file)])
        assert result.exit_code == 1, result.output
        assert mock_import_file.call_count == 1

    @pytest.fixture
    def mock_db(self, mocker: Any) -> MagicMock:
        return mocker.patch(
            "moneybin.database.get_database",
            return_value=MagicMock(),
        )

    @pytest.fixture
    def mock_import_file(self, mocker: Any) -> MagicMock:
        return mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(),
        )

    @pytest.fixture
    def mock_import_file_raises_confirm(self, mocker: Any) -> MagicMock:
        """import_file raises ImportConfirmationRequiredError on first call."""
        return mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(),
        )

    def test_confirm_flag_passes_confirm_true_to_service(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--confirm passes confirm=True to service; import proceeds."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--confirm"])

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["confirm"] is True

    def test_batch_receipt_keeps_confirmation_work_visible_and_nonzero(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """A batch with saved work and a pending choice is partial, not successful."""
        saved = tmp_path / "saved.csv"
        pending = tmp_path / "pending.csv"
        for path in (saved, pending):
            path.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        confirmation = _make_confirmation_error().outcome
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=BatchImportResult(
                per_file=[
                    PerFileResult(
                        path=str(saved),
                        status="imported",
                        source_type="tabular",
                        rows_loaded=2,
                    ),
                    PerFileResult(
                        path=str(pending),
                        status="confirmation_required",
                        source_type=None,
                        confirmation_payload={
                            "channel": confirmation.channel,
                            "reason": confirmation.reason,
                        },
                    ),
                ],
                transforms_applied=False,
                transforms_duration_seconds=None,
            ),
        )

        result = runner.invoke(
            app, ["files", str(saved), str(pending), "--output", "json"]
        )

        assert result.exit_code == 1
        payload = json.loads(result.stdout)
        assert payload["data"]["imported_count"] == 1
        assert payload["data"]["confirmation_required_count"] == 1
        pending_row = payload["data"]["files"][1]
        assert pending_row["status"] == "confirmation_required"
        assert pending_row["confirmation_payload"]["reason"] == "unknown_layout"

    @pytest.mark.parametrize("output", ["text", "json"])
    def test_batch_asks_one_sign_question_for_one_layout(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path, output: str
    ) -> None:
        """Three files of one layout get one question and one set of commands."""
        paths = [tmp_path / f"card-{i}.pdf" for i in range(3)]
        for path in paths:
            path.write_bytes(b"%PDF-1.4 fake")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=BatchImportResult(
                per_file=[
                    PerFileResult(
                        path=str(path),
                        status="confirmation_required",
                        source_type=None,
                        confirmation_payload={
                            "channel": "pdf",
                            "reason": "sign_convention",
                            "sign_convention": "negative_is_income",
                            "sign_prior_convention": None,
                            "layout_key": "layout-a",
                            "files_waiting": 3,
                        },
                    )
                    for path in paths
                ],
                transforms_applied=False,
                transforms_duration_seconds=None,
            ),
        )

        result = runner.invoke(app, ["files", *map(str, paths), "--output", output])

        assert result.exit_code == 1
        if output == "json":
            text = "\n".join(json.loads(result.stdout)["actions"])
        else:
            text = " ".join(result.stdout.split())
        assert "--accept" not in text
        assert text.count("3 files are waiting on this same question") == 1
        assert text.count("--sign negative_is_expense") == 1
        assert text.count("--confirm") == 1

    def test_a_created_account_is_named_in_the_json_envelope(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A mint no longer stops the import, so the envelope has to name it.

        Structured, not prose: an agent that just created an account needs to
        answer "which one, and was that right?" without parsing a log line.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["files", str(csv_file), "--confirm", "--output", "json"]
        )

        assert result.exit_code == 0
        payload = json.loads(result.stdout)
        assert payload["data"]["files"][0]["accounts_created"] == [
            {"account_id": "acct00000001", "account_name": "WF Checking"}
        ]

    def test_a_created_account_lifts_the_batch_envelope_to_medium(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A mint is medium-tier content, so the declaration has to say so.

        ``ImportCreatedAccount.account_name`` is ``DataClass.USER_NOTE``, but the
        batch path builds a bare ``dict`` rather than the typed payload, so
        ``render_or_json`` cannot derive the tier from annotations and whatever
        ``batch_sensitivity`` says stands. A clean batch whose only notable
        content is a created account would otherwise ship an account label to
        scripts and agents under a ``low`` declaration, and the privacy-audit row
        would inherit that under-declaration.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["files", str(csv_file), "--confirm", "--output", "json"]
        )

        payload = json.loads(result.stdout)
        # No confirmation, error or hint here — the mint is the only reason.
        first = payload["data"]["files"][0]
        assert not (
            first.get("confirmation_payload") or first.get("error") or first.get("hint")
        )
        assert payload["summary"]["sensitivity"] == "medium"

    def test_a_created_account_is_named_in_text_output(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The human running the bare command sees the account by name.

        The JSON branch alone would leave the default invocation — the one a
        person actually types — silent about an account that just appeared.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--confirm"])

        assert result.exit_code == 0
        assert "WF Checking" in result.output

    def test_the_rename_hint_names_a_command_that_can_actually_run(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """``accounts set --account-name`` takes a value, so the hint must show one.

        The option is declared ``str | None`` on ``accounts set``, so the
        advertised form ending at the flag exits with a missing-option-value
        usage error. A recovery the user cannot copy is not a recovery.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--confirm"])

        hint = next(
            line for line in result.output.splitlines() if "--account-name" in line
        )
        assert "--account-name <name>" in hint

    def test_the_merge_hint_names_the_recovery_for_a_pair_no_signal_finds(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """``accounts links run`` bare is a sweep, and a sweep misses the hard case.

        It proposes only pairs a signal reaches. The duplicate someone spots on
        an import is often the one that reaches none — a reissued card under a
        different institution name, an export whose label and last four both
        changed. Offering only the sweep sends that user to an empty queue and
        stops there, so the hint has to name the two-id form as well.
        """
        from moneybin.cli.main import app as root_app
        from tests.cli_command_helpers import moneybin_invocations

        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--confirm"])

        hint = next(
            line for line in result.output.splitlines() if "accounts links run" in line
        )
        assert re.search(r"'moneybin accounts links run <[^>]+> <[^>]+>'", hint), (
            f"no two-id form published in {hint!r}"
        )
        # Resolved rather than asserted as a literal, and scoped to this
        # command: the sibling rename hint in the same line carries a required
        # positional that placeholder-stripping removes, which the shared
        # whole-message helper reads as an unregistered command.
        pair_form = next(
            args
            for args in moneybin_invocations(hint)
            if args[:3] == ["accounts", "links", "run"]
        )
        assert CliRunner().invoke(root_app, [*pair_form, "--help"]).exit_code == 0

    def test_an_import_that_created_nothing_says_nothing(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Re-importing into a known account is the common case; keep it quiet.

        A line that prints on every import stops carrying the signal that
        something new appeared.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["files", str(csv_file), "--confirm", "--output", "json"]
        )

        assert result.exit_code == 0
        payload = json.loads(result.stdout)
        assert "accounts_created" not in payload["data"]["files"][0]

    def test_no_confirm_flag_passes_confirm_false(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Without --confirm, confirm=False is the default."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--new-account", "Chase"])

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["confirm"] is False

    def test_account_name_on_ofx_is_refused_through_the_real_service_guard(
        self,
        mock_db: MagicMock,
        tmp_path: Path,
    ) -> None:
        """The per-channel account-signal refusal, reached unmocked from the CLI.

        Deliberately does *not* take ``mock_import_file``: every other test in
        this class patches ``ImportService.import_file``, so none of them ever
        executes ``reject_unhonored_account_signals``. The guard runs at the top
        of ``import_file`` — before any database work — so mocking
        ``get_database`` alone is enough to reach it. Without this, a CLI-side
        regression that dropped the ``new_account`` kwarg would be caught only
        by the MCP suite.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")

        result = runner.invoke(app, ["files", str(ofx_file), "--new-account", "Chase"])

        assert result.exit_code != 0
        # OFX names its own accounts, so its honored set is empty.
        assert "new_account is not supported for a ofx import" in result.output
        assert "account_bindings" in result.output

    def test_mapping_flag_passed_as_overrides(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--mapping description=Memo is forwarded as overrides to service."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--mapping", "description=Memo"],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["overrides"] == {"description": "Memo"}

    def test_mapping_flag_multiple_overrides(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Multiple --mapping flags combine into a single override dict."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--mapping",
                "description=Memo",
                "--mapping",
                "date=Date",
            ],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["overrides"] == {"description": "Memo", "date": "Date"}

    def test_existing_override_flag_still_works(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Back-compat: --override field=column still functions as partial-merge."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--override", "description=Memo"],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["overrides"] == {"description": "Memo"}

    def test_account_confirmation_envelope_carries_proposals_on_files(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """`import files` surfaces account_proposals + the binding hint on the gate."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"description": "Memo"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("checking")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--new-account", "Checking", "--output", "json"],
        )

        assert result.exit_code == 1
        payload = json.loads(result.output)
        data = payload["data"]
        assert data["status"] == "confirmation_required"
        assert data["reason"] == "account_confirmation"
        # Local CLI JSON is unredacted; the sensitivity stamp stays.
        assert data["account_proposals"][0]["source_account_key"] == "checking"
        assert data["account_proposals"][0]["proposal_ref"] == "@0"
        assert any("--account-binding" in a for a in payload["actions"])
        # Mapping/accept hints are gated out for account_confirmation (noise —
        # the layout is settled and --accept without a binding loops the gate).
        assert not any("--mapping" in a for a in payload["actions"])

    def test_account_recovery_replays_the_bindings_already_supplied(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A partial answer must survive into the command that completes it.

        Retries persist no state, so every binding has to be re-sent together.
        ``import files`` did not forward the answers already given, so a
        two-account file answered one at a time printed a command that dropped
        the first answer and could never converge.

        The answer comes back as its ref, never as the key the caller typed.
        ``checking`` is the answered account, so the gate skipped it and it is
        absent from ``account_proposals`` — the earlier version of this test
        asserted the raw key was echoed "because it names no proposal here",
        which is what kept a tabular source key (``slugify(account_name)``, and
        a real label routinely carries the number) in an unredacted
        ``actions[]``.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("savings", ref="@1")],
            ratified_bindings={"@0": "acct_known01"},
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--account-binding",
                "checking=acct_known01",
                "--output",
                "json",
            ],
        )

        payload = json.loads(result.output)
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)
        # The answer survives — under its ref, and the key the caller typed is
        # nowhere in the line.
        assert "@0=acct_known01" in recovery
        assert "checking" not in json.dumps(payload["actions"])
        assert "@1=<account|new>" in recovery

    def test_interactive_account_recovery_replays_the_bindings_already_supplied(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The TTY twin of the test above — same defect, the other branch.

        ``import files`` picks between the JSON envelope and this human-readable
        prompt on ``sys.stdout.isatty()``, and only the JSON side forwarded the
        answers already supplied. ``_render_confirmation_prompt`` accepts
        ``account_bindings`` and hands them to the recovery builder, so the gap
        was one unpassed argument at the call site: a terminal user answering a
        two-account file one account at a time was handed a command that dropped
        the first answer, and running it re-raised the gate it had just
        satisfied.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("savings", ref="@1")],
            ratified_bindings={"@0": "acct_known01"},
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        # Force the interactive (TTY) branch — patch the module's sys.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--account-binding", "checking=acct_known01"],
        )

        recovery = next(
            line for line in result.output.splitlines() if "--account-binding" in line
        )
        # Ref-keyed on this branch too. The terminal is a friendlier audience
        # than a JSON pipe, but one builder serves both, so neither can drift.
        assert "@0=acct_known01" in recovery
        assert "checking" not in recovery
        assert "@1=<account|new>" in recovery

    def test_interactive_prompt_carries_read_options_on_every_retry_line(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """`_render_confirmation_prompt` threads every set read option through.

        The `import files --confirm`, `import files --mapping ...`, and
        `import confirm --accept` lines it prints must all carry the exact
        options the original call used — a copy-pasted retry must not
        silently fall back to auto-detection.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=0.7, tier="medium", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"amount": "Amount"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="unknown_layout",
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--date-format",
                "%Y%m%d",
                "--sheet",
                "Transactions",
                "--delimiter",
                ";",
            ],
        )

        confirm_line = next(
            ln
            for ln in result.output.splitlines()
            if "import files" in ln and "--confirm" in ln
        )
        mapping_line = next(
            ln for ln in result.output.splitlines() if "--mapping description=" in ln
        )
        accept_line = next(
            ln
            for ln in result.output.splitlines()
            if "import confirm" in ln and "--accept" in ln
        )
        preview_line = next(
            ln for ln in result.output.splitlines() if "import preview" in ln
        )
        # Every printed line carries the same set, the preview line included:
        # a preview that read the file differently than the import it
        # previews would report a different header decision and row count.
        for line in (confirm_line, mapping_line, accept_line, preview_line):
            assert "--date-format %Y%m%d" in line, line
            assert "--sheet Transactions" in line, line
            # shlex quotes ';' as a shell metacharacter.
            assert (
                "--delimiter" in line
                and shlex.split(line)[shlex.split(line).index("--delimiter") + 1] == ";"
            ), line

    def test_repeating_one_ref_with_two_answers_is_refused(
        self, mock_db: MagicMock, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Two answers for one account must not be settled by argument order.

        ``_parse_kv`` builds a dict, so a repeated key silently kept the last
        value — the caller's first answer vanished with nothing said, and the
        service never saw a conflict to refuse. That is the same
        two-answers-one-account case ``_resolve_binding_targets`` raises on when
        it arrives as a ref *and* a source key; arriving twice under one ref is
        not a different question, and answering it by argument order is the
        silent-attachment failure this whole gate exists to prevent.

        Refused in ``_parse_kv`` rather than per-flag, so ``--override`` and
        ``--account-meta`` get the same treatment from one place.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--account-binding",
                "@0=acct_a",
                "--account-binding",
                "@0=acct_b",
            ],
        )

        assert result.exit_code != 0
        # Stderr, not the log: a binding value can be a raw source key.
        assert "@0" in result.stderr
        assert "--account-binding" in result.stderr
        assert "acct_a" not in caplog.text

    @pytest.mark.parametrize(
        ("argv_tail", "marker"),
        [
            (
                [
                    "--account-binding",
                    "987654321098=a",
                    "--account-binding",
                    "987654321098=b",
                ],
                "twice",
            ),
            (["--account-binding", "987654321098"], "Invalid"),
        ],
        ids=["duplicate-key", "malformed-arg"],
    )
    def test_a_rejected_flag_quotes_the_key_it_rejected(
        self,
        mock_db: MagicMock,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        argv_tail: list[str],
        marker: str,
    ) -> None:
        """``--account-binding`` accepts a raw source key, so its refusals hold one.

        On OFX that key is the institution's ``<ACCTID>``. Both of ``_parse_kv``'s
        refusals once wrote it through ``logger.error`` — the duplicate-value one
        quoting ``key``, the malformed-argument one quoting the whole ``raw``
        token — and a log file is the "artifact that outlives the session"
        `.claude/rules/security.md` names as a boundary.

        The service-layer siblings were fixed earlier in this PR; this is the CLI
        entry point ahead of them, which the caller reaches *first*.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), *argv_tail])

        assert result.exit_code != 0
        emitted = result.output + caplog.text
        # Labels, keys and messages are not pattern-masked; the refusal quotes it.
        assert "987654321098" in emitted, emitted
        assert marker in emitted, emitted

    def test_repeating_one_ref_with_the_same_answer_is_agreement(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """Restating an answer is not a conflict — the service says so too.

        ``_apply_account_bindings`` treats a repeated identical id as agreement
        rather than contradiction ("an agent answering a gate re-sends what it
        already had"), so the parser must not be stricter than the layer it
        feeds.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "files",
                str(csv_file),
                "--account-binding",
                "@0=acct_a",
                "--account-binding",
                "@0=acct_a",
            ],
        )

        assert result.exit_code == 0, result.output

    def test_multi_file_refuses_account_bindings(self, tmp_path: Path) -> None:
        """Warn-and-drop is the loop the MCP twin hard-refuses for this same input.

        A ``source_account_key`` is only unambiguous within one file and the
        batch path cannot route bindings per-file, so a dropped answer returns
        the identical ``account_confirmation`` on every re-run. The other
        per-file flags in that warning are *overrides*; this one is an answer to
        a gate, which is why ``import_files`` refuses it outright.
        """
        first = tmp_path / "a.csv"
        second = tmp_path / "b.csv"
        for path in (first, second):
            path.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(first), str(second), "--account-binding", "@0=new"],
        )

        assert result.exit_code != 0
        assert "single" in result.output.lower()

    def test_ofx_account_confirmation_names_a_command_that_runs(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """An OFX gate names `import confirm`, the same command every gate names.

        The premise this test used to carry — that `import confirm` would
        bounce an OFX with a usage error — is not true of the CLI. It takes a
        file path, not a staged preview id (that is the MCP tool), and
        `moneybin import confirm <file>.ofx --accept` imports. `--accept`
        ratifies nothing on a channel with no mapping, but it satisfies the
        command's require-an-action guard, which is exactly the form
        `InboxService` has always emitted for an account gate on any channel.

        Naming `import files` instead had a cost beyond the second vocabulary:
        only `import confirm` calls `archive_confirmed_file`, so answering a
        pending inbox file with `import files` left it in `pending/` to be
        offered again forever.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("1111")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(app, ["files", str(ofx_file), "--output", "json"])

        assert result.exit_code == 1
        payload = json.loads(result.output)
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)
        assert "moneybin import confirm" in recovery
        assert "import files" not in recovery
        assert "@0=<account|new>" in recovery
        # Required by the command's own guard, and what InboxService emits.
        assert "--accept" in recovery

    # Only the cells that actually reach a print site. `confirm` on a TTY takes
    # the account_confirmation branch and exits before any preview hint, so
    # including it would add a cell that passes with the guard removed —
    # coverage that reads real and proves nothing.
    @pytest.mark.parametrize(
        ("command", "tty"),
        [("files", True), ("files", False), ("confirm", False)],
    )
    def test_an_ofx_gate_never_names_import_preview(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
        command: str,
        tty: bool,
    ) -> None:
        """`import preview` has no OFX path, so no OFX recovery may name it.

        The grid is the test. This hint is printed from four places — the
        `import files` envelope, the shared text prompt, and both of
        `import confirm`'s recovery paths — and they were written far enough
        apart that fixing one taught nothing about the others: the first round
        guarded the `import files` envelope alone, and a reviewer found a
        survivor in the very next round. Asserting per entry point *and* per
        render mode is what makes the next survivor fail here instead of
        shipping.

        Pasting it costs a full round trip to learn nothing: `import preview`
        runs tabular detection with one special route for PDF, so on OFX it
        fails rather than inspecting the proposal the caller was told to read.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("1111")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = tty

        argv = [command, str(ofx_file)]
        if command == "confirm":
            argv.append("--accept")
        if not tty:
            argv.extend(["--output", "json"])

        caplog.set_level(logging.INFO, logger="moneybin.cli.commands.import_cmd")
        result = runner.invoke(app, argv)

        # Both sinks, because one of the four sites emits through `logger.info`
        # rather than `typer.echo` — asserting on `result.output` alone would
        # pass while that site printed the dead command.
        emitted = result.output + caplog.text
        assert "import preview" not in emitted, emitted
        # The recovery that *does* run on this channel is still offered, so this
        # asserts a narrowed hint rather than a silenced one.
        assert "--account-binding" in emitted, emitted

    def test_an_ofx_confirm_failure_never_names_import_preview(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The fourth print site: `import confirm`'s catch-all failure hint.

        Separate from the grid above because no cell of it reaches here — the
        catch-all fires only for a reason none of the named branches claim, and
        it is the one site that emits through ``logger.info``. Its hint named
        both `import preview` and a corrected `--mapping`, neither of which
        exists on OFX, so the whole line was unrunnable on this channel.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=0.2, tier="low", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="unknown_layout",
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        caplog.set_level(logging.INFO, logger="moneybin.cli.commands.import_cmd")
        result = runner.invoke(app, ["confirm", str(ofx_file), "--accept"])

        emitted = result.output + caplog.text
        assert "import preview" not in emitted, emitted
        # The failure itself is still reported — this narrows the recovery, it
        # does not swallow the error.
        assert "unknown_layout" in emitted, emitted

    def test_the_recovery_action_never_carries_the_account_number(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """``actions[]`` is outside the redaction walk, so it must not hold a key.

        ``render_or_json`` applies ``redact_typed`` to ``data`` alone, so a
        recovery command keyed by ``source_account_key`` hands an OFX
        ``<ACCTID>`` — a full account number — to whatever reads the JSON, and
        the CLI's redaction contract is the same one MCP has (``cli.md``: never
        assume CLI users are trusted enough to skip redaction).

        ``proposal_ref`` is the referent that survives this: it names the same
        account and discloses nothing, which is the whole reason it exists.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        acctid = "000123456789"
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict(acctid)],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(app, ["files", str(ofx_file), "--output", "json"])

        payload = json.loads(result.output)
        assert acctid not in json.dumps(payload["actions"])
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)
        assert "@0=<account|new>" in recovery

    def test_the_confirmation_data_carries_the_account_number_unredacted(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """``data`` is the other half of the same leak, and it is the bigger half.

        ``actions[]`` escaped redaction because the walk never reaches it. This
        path escapes for a different reason: the walk runs on ``envelope.data``,
        but ``_confirmation_envelope_data`` hands it a bare ``dict``, and
        ``has_active_transform(dict)`` is False because a bare dict carries no
        ``Annotated`` field to find. So the walk is skipped entirely and the OFX
        ``<ACCTID>`` is emitted verbatim on the surface built to be machine-read.

        Two different identifiers share the word "account" here and only one is
        sensitive, so both directions are asserted. The *institution's* account
        number (``source_account_key``, which on the OFX channel is the
        ``<ACCTID>`` the bank issued) is CRITICAL and must mask. *MoneyBin's own*
        minted account id (``proposed_account_id``, ``candidates[].account_id``)
        is a synthetic opaque ``uuid4().hex[:12]`` classed RECORD_ID, and must
        stay readable — it is the value a caller binds to, so masking it would
        break the gate rather than protect anything. A future declaration that
        confuses the two fails here.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        acctid = "000123456789"
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict(acctid)],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(app, ["files", str(ofx_file), "--output", "json"])

        payload = json.loads(result.output)
        proposal = payload["data"]["account_proposals"][0]
        # Local CLI JSON is unredacted.
        assert proposal["source_account_key"] == acctid
        # MoneyBin's own ids and the positional referent: readable, because
        # these are what an answer names.
        assert proposal["proposal_ref"] == "@0"
        assert proposal["proposed_account_id"] == "prov12345678"
        assert proposal["candidates"][0]["account_id"] == "cand87654321"

    def test_a_binding_already_answered_comes_back_as_its_ref(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Re-keying only the surfaced half would leave the leak in place.

        A two-account statement answered one at a time is exactly why the
        recovery replays the bindings already given — and replaying the
        caller's own ``<ACCTID>`` key puts the account number back into
        ``actions[]`` through the other door. Every key in the printed command
        is a ref, so the whole line is safe to hand to a script.

        The answered account is **absent** from ``account_proposals``:
        ``_gate_account_proposals`` skips every account a binding already
        decided, so a fixture that keeps it here describes a state the service
        cannot produce — and re-keying from the surfaced proposals alone then
        looks sufficient when it is not. ``ratified_bindings`` carries the
        answer instead, keyed by the ref only the gate can assign.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        answered, pending = "000123456789", "000987654321"
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict(pending, ref="@1")],
            ratified_bindings={"@0": "acct_known01"},
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app,
            [
                "files",
                str(ofx_file),
                "--account-binding",
                f"{answered}=acct_known01",
                "--output",
                "json",
            ],
        )

        payload = json.loads(result.output)
        rendered = json.dumps(payload["actions"])
        assert answered not in rendered
        assert pending not in rendered
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)
        assert "@0=acct_known01" in recovery
        assert "@1=<account|new>" in recovery

    @pytest.mark.parametrize("suffix", [".ofx", ".pdf", ".csv"])
    def test_the_account_recovery_it_prints_actually_parses(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
        suffix: str,
    ) -> None:
        """Run the printed command back through the CLI, on every channel.

        The test this sits beside asserted which command was named and never
        ran it, so its claim that the other one "would bounce with a usage
        error" went unchecked for as long as it was false. Re-invoking is what
        makes the assertion about the command rather than about the string.
        """
        source = tmp_path / f"statement{suffix}"
        source.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        channels: dict[str, Channel] = {
            ".ofx": "ofx",
            ".pdf": "pdf",
            ".csv": "tabular",
        }
        channel = channels[suffix]
        outcome = ConfirmationRequired(
            channel=channel,
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("1111")],
        )
        gated = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        payload = json.loads(
            runner.invoke(app, ["files", str(source), "--output", "json"]).output
        )
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)

        # Strip the surrounding prose, then fill the placeholder as a user would.
        quoted = recovery[recovery.index("moneybin") : recovery.index("` ")]
        argv = [a.replace("<account|new>", "new") for a in shlex.split(quoted)[1:]]
        assert argv[0] == "import"
        gated.side_effect = None
        gated.return_value = _make_import_result()
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )

        rerun = runner.invoke(app, argv[1:])

        assert rerun.exit_code == 0, f"{channel}: {rerun.output}"
        assert sent_options(gated.call_args)["account_bindings"] == {"@0": "new"}

    def test_the_account_recovery_carries_the_institution_it_was_given(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """An --institution the user had to supply survives into the printed recovery.

        `resolve_institution` raises before the account gate, so the only way to
        reach that gate on such a file is `import files x.ofx --institution
        chase`. The recovery printed there dropped the flag, so pasting it hit
        the institution error again — a command MoneyBin printed that does not
        run, which is the defect the unified recovery was meant to end.

        Re-invokes rather than asserting on the string alone: the flag has to
        reach the service, not just appear in the text.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("1111")],
        )
        gated = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        payload = json.loads(
            runner.invoke(
                app,
                ["files", str(ofx_file), "--institution", "chase", "--output", "json"],
            ).output
        )
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)

        assert "--institution chase" in recovery

        quoted = recovery[recovery.index("moneybin") : recovery.index("` ")]
        argv = [a.replace("<account|new>", "new") for a in shlex.split(quoted)[1:]]
        gated.side_effect = None
        gated.return_value = _make_import_result()
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )

        rerun = runner.invoke(app, argv[1:])

        assert rerun.exit_code == 0, rerun.output
        assert sent_options(gated.call_args)["institution"] == "chase"
        # The printed command answers by ref, and the ref reaches the service
        # intact — the round trip is what proves the safe key is also usable.
        assert sent_options(gated.call_args)["account_bindings"] == {"@0": "new"}

    def test_account_confirmation_tty_renders_proposals(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Interactive TTY prompt shows source keys + candidates to bind."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"description": "Memo"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("checking")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        # Force the interactive (TTY) branch — patch the module's sys.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(
            app, ["files", str(csv_file), "--new-account", "Checking"]
        )

        assert "Account binding required" in result.output
        assert "cand87654321" in result.output  # the candidate account id
        assert "--account-binding" in result.output
        assert "@0" in result.output
        assert "account: checking" in result.output

    def test_account_confirmation_tty_renders_ledger_overlap(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The account decision shows how much incoming history already matches."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4 fake\n")
        outcome = ConfirmationRequired(
            channel="pdf",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[
                _account_proposal_dict(
                    "pdf_doc_1234567890abcdef",
                    overlap=LedgerOverlap(
                        comparable=2,
                        matched=2,
                        window_start=date(2024, 1, 15),
                        window_end=date(2024, 1, 20),
                    ),
                )
            ],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(pdf_file)])

        assert "ledger overlap: 2/2 matched" in result.output
        assert "2024-01-15 to 2024-01-20" in result.output

    def test_account_confirmation_tty_distinguishes_no_comparable_period(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Zero comparable rows is absence of evidence, not zero matched history."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4 fake\n")
        outcome = ConfirmationRequired(
            channel="pdf",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[
                _account_proposal_dict(
                    "pdf_doc_1234567890abcdef",
                    overlap=LedgerOverlap(
                        comparable=0,
                        matched=0,
                        window_start=None,
                        window_end=None,
                    ),
                )
            ],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(pdf_file)])

        assert "ledger overlap: no comparable transactions" in result.output
        assert "0/0 matched" not in result.output

    def test_the_tty_prompt_prints_the_institutions_account_number(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The terminal is the third surface this leak reached, and the last.

        ``actions[]`` and the JSON ``data`` are both masked now, but
        ``_echo_account_proposals`` writes straight to the terminal and never
        passes through ``render_or_json``, so no redaction walk runs on it at
        all. On OFX ``source_account_key`` is the ``<ACCTID>`` the *institution*
        issued, and this PR's own gate is what first routes OFX through here —
        before it, OFX bound silently and never reached this print.

        ``.claude/rules/cli.md`` is explicit that redaction is identical across
        CLI and MCP, so the fix masks by the same declaration rather than
        trusting the terminal. The *positional referent* stays readable because
        it is the answer: ``@0`` is what ``--account-binding`` accepts on every
        channel, and unlike the masked key it is safe to type.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        acctid = "000123456789"
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict(acctid)],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(ofx_file)])

        # Local terminal output is unredacted; the referent is what is typed.
        assert acctid in result.output
        assert "@0" in result.output

    def test_sign_convention_tty_shows_evidence_and_sign_recovery(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Interactive prompt renders a card sign flip honestly.

        It must show the matched disclosures and the printed-vs-recorded rows,
        and name the --confirm / --sign recovery — never "Validation failed"
        (this is a proposal) or --mapping (a dead-end loop for a PDF).
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4 fake\n")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_sign_confirmation_error(),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(pdf_file)])

        # Evidence + printed-vs-recorded rows are visible.
        assert "Minimum Payment Due" in result.output
        assert "12.50" in result.output
        assert "-12.50" in result.output
        # Honest recovery, no mislabeling.
        assert "--confirm" in result.output
        assert "--sign negative_is_expense" in result.output
        assert "Validation failed" not in result.output
        assert "--mapping" not in result.output

    def test_sign_convention_json_envelope_carries_evidence_and_recovery(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """--output json surfaces the sign proposal + honest recovery actions."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4 fake\n")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_sign_confirmation_error(),
        )

        result = runner.invoke(app, ["files", str(pdf_file), "--output", "json"])

        assert result.exit_code == 1
        payload = json.loads(result.output)
        data = payload["data"]
        assert data["reason"] == "sign_convention"
        assert data["sign_convention"] == "negative_is_income"
        assert data["sign_evidence"] == ["Minimum Payment Due", "New Balance"]
        assert data["sign_sample_rows"][0]["as_recorded"] == "-12.50"
        actions = payload["actions"]
        assert any("--confirm" in a for a in actions)
        assert any("--sign negative_is_expense" in a for a in actions)
        # No tabular mapping/validation/preview language for a sign flip.
        assert not any("Validation failed" in a for a in actions)
        assert not any("--mapping" in a for a in actions)
        assert not any("import preview" in a for a in actions)

    def test_unknown_layout_non_tty_emits_json_envelope(
        self,
        mock_db: MagicMock,
        mock_import_file_raises_confirm: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A confirmation envelope retains its shape and exits nonzero."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--output", "json"],
        )

        assert result.exit_code == 1
        payload = json.loads(result.output)
        # Top-level envelope shape must match MCP (build_envelope output).
        assert payload["status"] == "ok"
        assert "summary" in payload
        assert "data" in payload
        assert "actions" in payload
        assert payload["data"]["status"] == "confirmation_required"
        assert payload["data"]["channel"] == "tabular"
        assert "proposed_mapping" in payload["data"]
        assert "samples" in payload["data"]

    def test_redirected_text_confirmation_stays_text(
        self,
        mock_db: MagicMock,
        mock_import_file_raises_confirm: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Redirecting text does not silently substitute a JSON envelope."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdin.isatty.return_value = False
        mock_sys.stdout.isatty.return_value = False

        result = runner.invoke(app, ["files", str(csv_file), "--output", "text"])

        assert result.exit_code == 1
        assert "Confirmation required" in result.output
        assert "moneybin import files" in result.output
        assert "--confirm" in result.output
        assert not result.output.lstrip().startswith("{")

    def test_consumed_header_actions_do_not_prescribe_another_mapping(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """No mapping restores a row already read as column names.

        The reason was wired into the MCP action builders and not the CLI, so
        both catch blocks fell into the generic branch and told the user to
        retry with another mapping — which returns the same refusal.
        """
        csv_file = tmp_path / "headerless.csv"
        csv_file.write_text("2026-01-05,-4.50,Coffee\n")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=csv_file.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(reason="header_row_consumed"),
        )

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--format", "acme_fmt", "--output", "json"],
        )

        assert result.exit_code == 1
        payload = json.loads(result.output)
        assert payload["data"]["reason"] == "header_row_consumed"
        actions = payload["actions"]
        assert any(f"moneybin import files {csv_file}" in a for a in actions), actions
        assert any("moneybin import formats delete acme_fmt" in a for a in actions), (
            actions
        )
        assert not any("correct the saved format" in a for a in actions), actions
        assert not any("--mapping <field>=<column>" in a for a in actions), actions
        assert not any("--confirm to accept" in a for a in actions), actions

    def test_consumed_header_retry_keeps_the_formats_own_worksheet(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The printed retry carries the sheet the dropped format was selecting.

        The caller passed no ``--sheet``, so the value can only reach the
        command through the confirmation. Without it the retry auto-selects
        the largest worksheet — a different import, silently.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=book.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_row_consumed",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )

        result = runner.invoke(
            app,
            ["files", str(book), "--format", "acme_fmt", "--output", "json"],
        )

        actions = json.loads(result.output)["actions"]
        retry = next(
            shlex.split(cmd)
            for action in actions
            for cmd in re.findall(r"`([^`]+)`", action)
            if cmd.startswith("moneybin import files")
        )
        assert retry == [
            "moneybin",
            "import",
            "files",
            str(book),
            "--sheet",
            "Statement",
        ]

    def test_consumed_header_preview_hint_drops_the_stale_format(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The `import preview` hint must not re-name the stale format.

        `_can_preview` built `preview_args_str` from the caller's raw
        options, so for `header_row_consumed` it carried `--format
        <stale-name>` — contradicting the recovery text just above it
        ("re-run without --format") and previewing with the same corrupted
        header. It must prefer `outcome.retry_read_options`, which carries
        the sheet the format was selecting but not the format name itself.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=book.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_row_consumed",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )

        result = runner.invoke(
            app,
            ["files", str(book), "--format", "acme_fmt", "--output", "json"],
        )

        actions = json.loads(result.output)["actions"]
        preview = next(
            shlex.split(cmd)
            for action in actions
            for cmd in re.findall(r"`([^`]+)`", action)
            if cmd.startswith("moneybin import preview")
        )
        assert "--format" not in preview
        assert "acme_fmt" not in preview
        assert preview == [
            "moneybin",
            "import",
            "preview",
            str(book),
            "--sheet",
            "Statement",
        ]

    def test_ambiguous_header_preview_hint_keeps_the_format(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A non-consumed-header reason must still preview the caller's read.

        The guard on the fix above has to be the *reason*, not the presence
        of `retry_read_options`. `_import_tabular` builds that field once and
        attaches it at all four sites that can raise `header_row_consumed` —
        but three take their reason from `classify_unconfirmable_plan`, which
        also returns `header_position_ambiguous`. So this outcome carries the
        corrected options while describing a refusal the format did not
        cause.

        `header_position_ambiguous_recovery` deliberately keeps `--format` in
        the command it prints, and this hint renders directly beneath it. A
        truthiness check on `retry_read_options` would drop the flag here and
        print two adjacent lines describing two different reads.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=book.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_position_ambiguous",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )

        result = runner.invoke(
            app,
            ["files", str(book), "--format", "acme_fmt", "--output", "json"],
        )

        actions = json.loads(result.output)["actions"]
        preview = next(
            shlex.split(cmd)
            for action in actions
            for cmd in re.findall(r"`([^`]+)`", action)
            if cmd.startswith("moneybin import preview")
        )
        assert preview == [
            "moneybin",
            "import",
            "preview",
            str(book),
            "--format",
            "acme_fmt",
        ]

    def test_consumed_header_hint_keeps_the_worksheet_out_of_the_log(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A worksheet name is the user's own text; the log allowlist bars it.

        The recovery gained read options, and ``--sheet`` carries a name out
        of the user's workbook. It goes to stderr like every other command
        this CLI prints; only the static diagnostic reaches the logger.

        Spies on the module logger rather than reading ``caplog``: this
        command's records do not reach that fixture (the tests above union it
        with ``result.output`` for exactly that reason), so a ``not in
        caplog.text`` assertion here would pass against an empty string and
        guard nothing. Every logger call is inspected instead, which cannot.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_row_consumed",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )
        # The text branch is TTY-gated; without this the command renders the
        # JSON envelope instead and the logger path under test never runs.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True
        spy = mocker.patch("moneybin.cli.commands.import_cmd.logger")

        result = runner.invoke(
            app, ["confirm", str(book), "--accept", "--format", "acme_fmt"]
        )

        logged = " ".join(
            str(arg)
            for call in spy.method_calls
            for arg in call.args  # type: ignore[attr-defined]
        )
        # Positive control: the static diagnostic still goes to the logger, so
        # the assertions below are read against a populated string.
        assert "consumed as the header" in logged, logged
        assert "Statement" not in logged, logged
        assert "moneybin import files" not in logged, logged
        assert "--sheet Statement" in result.output, result.output

    def test_consumed_header_interactive_prompt_drops_the_format_flag(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The interactive TTY prompt must not loop the caller back into --format.

        `_render_confirmation_prompt` had no `header_row_consumed` branch of
        its own, so it fell into the generic ``else`` — which replays
        ``read_args_str`` (still carrying ``--format``) on every suggested
        command. An interactive user has no JSON envelope to read the real
        recovery from, so that generic advice was a closed loop.
        """
        csv_file = tmp_path / "headerless.csv"
        csv_file.write_text("2026-01-05,-4.50,Coffee\n")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=csv_file.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(reason="header_row_consumed"),
        )
        # The text branch is TTY-gated; without this the command renders the
        # JSON envelope instead and the branch under test never runs.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(csv_file), "--format", "acme_fmt"])

        assert result.exit_code == 1
        # Every suggested files/confirm command, whichever quoting style
        # printed it — a naive `"--format" not in result.output` would fail
        # for the wrong reason, since the prose legitimately explains "the
        # same read options minus --format".
        commands = re.findall(
            r"moneybin import (?:files|confirm)\b[^\n`]*", result.output
        )
        assert commands, result.output
        # NEGATIVE: no suggested files/confirm command still carries
        # --format — that is exactly the command that reproduces this refusal.
        assert not any("--format" in cmd for cmd in commands), commands
        # POSITIVE: the real recovery — the same read options, without
        # --format — is actually printed and is copy-pasteable as such.
        retry = next(cmd for cmd in commands if "import files" in cmd)
        assert shlex.split(retry) == ["moneybin", "import", "files", str(csv_file)]
        assert "moneybin import formats delete acme_fmt" in result.output, result.output

    def test_consumed_header_interactive_preview_hint_drops_the_stale_format(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The interactive preview hint must not re-name the stale format either.

        The test above's regex captures only ``import files|confirm``
        commands, which cannot see the ``import preview`` hint printed just
        below them — that line built its flags from ``opts`` (the caller's
        raw options) instead of ``outcome.retry_read_options``, so it kept
        printing ``--format <stale-name>`` immediately under text telling the
        user to drop it.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        # This test isolates recovery rendering from source preparation.
        mocker.patch(
            "moneybin.services.import_service.read_tabular_import_source",
            return_value=book.read_bytes(),
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_row_consumed",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(book), "--format", "acme_fmt"])

        assert result.exit_code == 1
        preview_lines = re.findall(r"moneybin import preview\b[^\n]*", result.output)
        assert preview_lines, result.output
        # Strip the trailing "   (inspect proposal in detail)" parenthetical
        # printed on the same line — it is prose, not part of the command.
        preview_cmd = preview_lines[0].split("   (")[0]
        preview = shlex.split(preview_cmd)
        assert "--format" not in preview
        assert "acme_fmt" not in preview
        assert preview == [
            "moneybin",
            "import",
            "preview",
            str(book),
            "--sheet",
            "Statement",
        ]

    def test_unreadable_date_interactive_prompt_names_the_real_recovery(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The interactive TTY prompt must not loop the caller through --confirm.

        `_render_confirmation_prompt` had no `unreadable_date` branch of its
        own, so it fell into the generic ``else``, which offers a bare
        ``--confirm`` / ``import confirm --accept`` (both ratify the same
        unreadable mapping and re-raise this exact refusal — the date field
        itself is what failed to parse) and a ``--mapping
        description=<column>`` hint (the wrong destination field: the date
        column is what needs remapping, not the description). An interactive
        user has no JSON envelope to read the real recovery from, so that
        generic advice was a closed loop.
        """
        from moneybin.services.import_confirmation import unreadable_date_recovery

        csv_file = tmp_path / "compact.csv"
        csv_file.write_text("Date,Amount,Memo\n20260105,-50.00,Coffee\n")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(reason="unreadable_date"),
        )
        # The text branch is TTY-gated; without this the command renders the
        # JSON envelope instead and the branch under test never runs.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["files", str(csv_file)])

        assert result.exit_code == 1
        # POSITIVE: the same text the JSON envelope path prints for this
        # reason — remap transaction_date, or supply --date-format — appears
        # verbatim, so the two surfaces agree.
        expected = unreadable_date_recovery(str(csv_file))
        assert expected in result.output, result.output
        # NEGATIVE: no suggested command re-raises the same refusal or names
        # the wrong destination field.
        commands = re.findall(
            r"moneybin import (?:files|confirm)\b[^\n`]*", result.output
        )
        assert commands, result.output
        assert not any("--mapping description=" in cmd for cmd in commands), commands
        assert not any(
            "confirm" in cmd and "--date-format" not in cmd for cmd in commands
        ), commands
        assert not any("import confirm" in cmd for cmd in commands), commands

    def test_unreadable_date_json_actions_name_both_recoveries(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """An unreadable date has two causes, and the actions must name both.

        `--date-format` alone is a dead end when a status column claimed the
        date alias: map_columns re-runs detection against whatever an override
        names, so a column correction recovers that file while a format aimed
        at the wrong column is refused again. `--mapping` alone is a dead end
        when the mapped column is right and its format simply has no candidate.
        The generic `--confirm` accept hint helps in neither case — it re-hits
        this gate, which fires ahead of resolve_or_confirm whatever signal it
        carries.
        """
        csv_file = tmp_path / "compact.csv"
        csv_file.write_text("Date,Amount,Memo\n20260105,-50.00,Coffee\n")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(reason="unreadable_date"),
        )

        result = runner.invoke(app, ["files", str(csv_file), "--output", "json"])

        assert result.exit_code == 1
        payload = json.loads(result.output)
        assert payload["data"]["reason"] == "unreadable_date"
        actions = payload["actions"]
        recovery = [a for a in actions if "--date-format" in a]
        assert recovery, actions
        # One action carries both, so neither cause is left without a fix.
        assert any("--mapping transaction_date=" in a for a in recovery), recovery
        assert not any("--confirm to accept" in a for a in actions)

    def test_unknown_layout_json_envelope_includes_tier(
        self,
        mock_db: MagicMock,
        mock_import_file_raises_confirm: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Confirmation envelope includes tier and score fields."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--output", "json"],
        )

        assert result.exit_code == 1
        payload = json.loads(result.output)
        # Top-level envelope shape must match MCP (build_envelope output).
        assert payload["status"] == "ok"
        assert "summary" in payload
        assert "data" in payload
        assert "actions" in payload
        data = payload["data"]
        assert "tier" in data
        assert "score" in data
        assert "reason" in data
        assert "flagged" in data
        assert "missing_required" in data
        assert "unmapped_columns" in data

    def test_low_tier_includes_missing_required_in_envelope(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Low-tier confirmation envelope includes missing_required fields."""
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                tier="low",
                score=0.2,
                missing_required=("amount", "date"),
            ),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Narration,Notes\nCoffee,memo\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--output", "json"],
        )

        assert result.exit_code == 1
        payload = json.loads(result.output)
        # Top-level envelope shape must match MCP (build_envelope output).
        assert payload["status"] == "ok"
        assert "summary" in payload
        assert "data" in payload
        assert "actions" in payload
        data = payload["data"]
        assert data["status"] == "confirmation_required"
        assert (
            "amount" in data["missing_required"] or "date" in data["missing_required"]
        )

    def test_confirm_flag_actor_kind_human(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """CLI always uses actor_kind='human'."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["files", str(csv_file), "--confirm"])

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs.get("actor_kind") == "human"

    def test_confirm_sign_flag_is_forwarded_with_confirm(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """`import files --confirm --confirm-sign` reaches the service unchanged."""
        csv_file = tmp_path / "card.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["files", str(csv_file), "--confirm", "--confirm-sign"],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["confirm"] is True
        assert call_kwargs["human_sign_confirmation"] is True

    def test_single_path_uses_import_file_not_batch(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Single-path + --confirm uses import_file directly (not import_files)."""
        mock_file = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(),
        )
        mock_batch = mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
        )

        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        runner.invoke(app, ["files", str(csv_file), "--confirm"])

        mock_file.assert_called_once()
        mock_batch.assert_not_called()


class TestImportConfirmCommand:
    """Verify the `moneybin import confirm` subcommand."""

    @pytest.fixture
    def mock_db(self, mocker: Any) -> MagicMock:
        return mocker.patch(
            "moneybin.database.get_database",
            return_value=MagicMock(),
        )

    @pytest.fixture
    def mock_import_file(self, mocker: Any) -> MagicMock:
        return mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(),
        )

    def test_confirm_with_accept_loads(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Import confirm <file> --accept calls service with confirm=True."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["confirm"] is True
        assert call_kwargs.get("actor_kind") == "human"

    def test_confirm_forwards_read_options_and_limit_overrides_to_the_service(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Confirmation replays every option that shapes the tabular read."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--format",
                "chase_credit",
                "--date-format",
                "%Y%m%d",
                "--number-format",
                "european",
                "--sheet",
                "Transactions",
                "--delimiter",
                ";",
                "--encoding",
                "latin-1",
                "--no-row-limit",
                "--no-size-limit",
            ],
        )

        assert result.exit_code == 0, result.output
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["format_name"] == "chase_credit"
        assert call_kwargs["date_format"] == "%Y%m%d"
        assert call_kwargs["number_format"] == "european"
        assert call_kwargs["sheet"] == "Transactions"
        assert call_kwargs["delimiter"] == ";"
        assert call_kwargs["encoding"] == "latin-1"
        assert call_kwargs["no_row_limit"] is True
        assert call_kwargs["no_size_limit"] is True

    def test_confirm_interactively_binds_an_existing_account_candidate(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Prompted and flagged bindings reach the same import service input."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping({}, {}, ()),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("source-key")],
        )
        mock_import_file.side_effect = [
            ImportConfirmationRequiredError(outcome),
            _make_import_result(),
        ]
        choose = mocker.patch("moneybin.cli.commands.import_cmd.choose_required")
        choose.return_value = "cand87654321"
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                output="text",
                page=False,
                width=80,
                height=24,
                style=False,
                color=False,
            ),
        )

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 0, result.output
        assert choose.call_args.kwargs["flag"] == "--account-binding"
        assert sent_options(mock_import_file.call_args_list[1])["account_bindings"] == {
            "@0": "cand87654321"
        }

    def test_confirm_prompted_and_explicit_binding_share_service_arguments(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The prompt only supplies the same binding an explicit flag supplies."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        explicit = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--account-binding",
                "@0=cand87654321",
            ],
        )
        assert explicit.exit_code == 0, explicit.output
        explicit_arguments: dict[str, Any] = dict(
            sent_options(mock_import_file.call_args)
        )

        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping({}, {}, ()),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("source-key")],
        )
        mock_import_file.reset_mock()
        mock_import_file.side_effect = [
            ImportConfirmationRequiredError(outcome),
            _make_import_result(),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            return_value="cand87654321",
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                output="text",
                page=False,
                width=80,
                height=24,
                style=False,
                color=False,
            ),
        )

        prompted = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert prompted.exit_code == 0, prompted.output
        assert sent_options(mock_import_file.call_args_list[1]) == explicit_arguments

    def test_confirm_json_account_gate_never_prompts(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping({}, {}, ()),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("source-key")],
        )
        mock_import_file.side_effect = ImportConfirmationRequiredError(outcome)
        choose = mocker.patch("moneybin.cli.commands.import_cmd.choose_required")

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )

        assert result.exit_code == 0, result.output
        choose.assert_not_called()

    def test_confirm_renders_recovery_after_one_stale_candidate_retry(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping({}, {}, ()),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("source-key")],
        )
        mock_import_file.side_effect = [
            ImportConfirmationRequiredError(outcome),
            ImportConfirmationRequiredError(outcome),
        ]
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            return_value="cand87654321",
        )
        mocker.patch(
            "moneybin.cli.commands.import_cmd.get_terminal_policy",
            return_value=MagicMock(
                interactive=True,
                output="text",
                page=False,
                width=80,
                height=24,
                style=False,
                color=False,
            ),
        )

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 1
        assert mock_import_file.call_count == 2
        assert "Re-run" in result.output

    def test_confirm_cancellation_does_not_retry_the_service(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping({}, {}, ()),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("source-key")],
        )
        mock_import_file.side_effect = ImportConfirmationRequiredError(outcome)
        mocker.patch(
            "moneybin.cli.commands.import_cmd.choose_required",
            side_effect=typer.Abort,
        )
        mocker.patch("moneybin.cli.commands.import_cmd.get_terminal_policy")

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code != 0
        assert mock_import_file.call_count == 1

    def test_confirm_accept_renders_sidecars_disputed_rows(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Codex's inbox_service.py:820 finding, closed at the review path.

        `import confirm` has no review-only invocation (bare, with neither
        --accept nor --mapping, is a usage error), so --accept is the only
        moment a sidecar-originated ratification happens. It must render the
        sidecar's persisted evidence before ratifying — an unattended
        `moneybin import inbox` sync is the only reason this sidecar exists,
        so nothing else ever showed this row to anyone. An unmapped,
        account-shaped cell (``ACCT-XY9Z``) must never reach the render.
        """
        import yaml

        csv_file = tmp_path / "statement.csv"
        csv_file.write_text(
            "2026-01-01,42.50,Coffee,ACCT-XY9Z\nDate,Amount,Description,AccountNumber\n"
        )
        sidecar = tmp_path / "statement.csv.pending.yml"
        sidecar.write_text(
            yaml.safe_dump({
                "channel": "tabular",
                "tier": "low",
                "score": 0.0,
                "reason": "header_position_ambiguous",
                "proposed_mapping": {
                    "transaction_date": "Date",
                    "amount": "Amount",
                    "description": "Description",
                },
                "samples": {},
                "header_position_ambiguous_rows": [
                    {
                        "transaction_date": "2026-01-01",
                        "amount": "42.50",
                        "description": "Coffee",
                    }
                ],
                "flagged": [],
                "missing_required": [],
                "unmapped_columns": [],
                "account_proposals": [],
                "actions": [],
            })
        )

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 0
        assert "Disputed row(s)" in result.output
        assert "2026-01-01" in result.output
        assert "ACCT-XY9Z" not in result.output

    def test_confirm_accept_tolerates_a_sidecar_without_the_new_key(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """An old sidecar written before this fix must still load and accept.

        No `header_position_ambiguous_rows` key at all — the shape every
        sidecar had before this change — must not crash `--accept`, and must
        show no evidence, exactly as before.
        """
        import yaml

        csv_file = tmp_path / "old.csv"
        csv_file.write_text("Date,Amount,Description\n2026-01-01,42.50,Coffee\n")
        sidecar = tmp_path / "old.csv.pending.yml"
        sidecar.write_text(
            yaml.safe_dump({
                "channel": "tabular",
                "tier": "high",
                "score": 0.9,
                "reason": "unknown_layout",
                "proposed_mapping": {},
                "samples": {},
                "flagged": [],
                "missing_required": [],
                "unmapped_columns": [],
                "account_proposals": [],
                "actions": [],
            })
        )

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 0
        assert "Disputed row(s)" not in result.output

    def test_confirm_names_the_account_it_created(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """Answering the gate is the moment an account is most likely to be new.

        `import confirm` is where a caller lands after binding an identity, so
        it owes the same report as `import files` — on both output formats.
        """
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(accounts_created=_MINTED),
        )
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        text = runner.invoke(app, ["confirm", str(csv_file), "--accept"])
        assert text.exit_code == 0
        assert "WF Checking" in text.output

        as_json = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )
        assert as_json.exit_code == 0
        payload = json.loads(as_json.stdout)
        assert payload["data"]["accounts_created"] == [
            {"account_id": "acct00000001", "account_name": "WF Checking"}
        ]

    def test_confirm_with_mapping_loads(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Import confirm <file> --mapping description=Memo calls service with override."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--mapping", "description=Memo"]
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["overrides"] == {"description": "Memo"}

    def test_confirm_sign_is_distinct_from_mapping_accept(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--confirm-sign, not --accept, carries the tabular sign decision."""
        csv_file = tmp_path / "card.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--confirm-sign"]
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["confirm"] is True
        assert call_kwargs["human_sign_confirmation"] is True

    def test_generated_sign_recoveries_parse_to_lossless_service_arguments(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Both generated human choices execute through the real confirm parser."""
        from moneybin.cli.commands.import_cmd import (
            _sign_recovery_commands,  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
        )

        csv_file = tmp_path / "Owner's card.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,50.00,Coffee\n")
        actions = _sign_recovery_commands(  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
            str(csv_file),
            ImportRequest(
                overrides={"description": "Merchant Name"},
                save_format=False,
                account="acct explicit",
                new_account="Owner's Card",
                account_bindings={"settled key": "acct existing", "minted card": "new"},
                account_metadata={
                    "minted card": {
                        "account_name": "Owner's Card",
                        "last_four": "1212",
                    }
                },
            ),
            channel="tabular",
        )

        for index, expected_sign in (
            (0, None),
            (1, "negative_is_expense"),
        ):
            command = actions[index].split(": ", 1)[1]
            tokens = shlex.split(command)
            result = runner.invoke(app, tokens[2:])

            assert result.exit_code == 0, result.output
            call_kwargs = sent_options(mock_import_file.call_args)
            assert call_kwargs["confirm"] is False
            assert call_kwargs["overrides"] == {"description": "Merchant Name"}
            assert call_kwargs["save_format"] is False
            assert call_kwargs["account"] == "acct explicit"
            assert call_kwargs["new_account"] == "Owner's Card"
            assert call_kwargs["account_bindings"] == {
                "settled key": "acct existing",
                "minted card": "new",
            }
            assert call_kwargs["account_metadata"] == {
                "minted card": {
                    "account_name": "Owner's Card",
                    "last_four": "1212",
                }
            }
            assert call_kwargs.get("sign") == expected_sign
            if index == 0:
                assert call_kwargs["human_sign_confirmation"] is True
            else:
                assert call_kwargs["human_sign_confirmation"] is False
            mock_import_file.reset_mock()

    @staticmethod
    def _run_printed_confirms(text: str, mock_import_file: MagicMock) -> None:
        """Run each printed ``import confirm`` command through the real parser."""
        commands = [
            line[line.index("moneybin import confirm") :]
            for line in text.splitlines()
            if "moneybin import confirm" in line
        ]
        assert len(commands) == 2
        for command, confirm_sign, sign in zip(
            commands, (True, False), (None, "negative_is_expense"), strict=True
        ):
            result = runner.invoke(app, shlex.split(command)[2:])

            assert result.exit_code == 0, result.output
            call_kwargs = sent_options(mock_import_file.call_args)
            assert call_kwargs["confirm"] is True
            assert call_kwargs["human_sign_confirmation"] is confirm_sign
            assert call_kwargs.get("sign") == sign
            mock_import_file.reset_mock()

    def test_batch_tabular_sign_commands_are_accepted_by_the_parser(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The batch's printed tabular sign commands are not usage errors."""
        paths = [tmp_path / "card-a.csv", tmp_path / "card-b.csv"]
        for path in paths:
            path.write_text("Date,Amount,Memo\n2025-01-01,50.00,Coffee\n")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=BatchImportResult(
                per_file=[
                    PerFileResult(
                        path=str(paths[0]),
                        status="confirmation_required",
                        source_type=None,
                        confirmation_payload={
                            "channel": "tabular",
                            "reason": "sign_convention",
                            "sign_convention": "negative_is_income",
                            "sign_prior_convention": None,
                        },
                    )
                ],
                transforms_applied=False,
                transforms_duration_seconds=None,
            ),
        )

        batch = runner.invoke(app, ["files", *map(str, paths)])

        self._run_printed_confirms(batch.stdout, mock_import_file)

    def test_inbox_tabular_sign_commands_are_accepted_by_the_parser(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """The drain's printed tabular sign commands are not usage errors."""
        pending = tmp_path / "pending" / "card.csv"
        pending.parent.mkdir()
        pending.write_text("Date,Amount,Memo\n2025-01-01,50.00,Coffee\n")
        service = MagicMock()
        service.root = tmp_path
        service.sync.return_value = InboxSyncResult(
            pending=[
                {
                    "filename": "card.csv",
                    "channel": "tabular",
                    "tier": "high",
                    "reason": "sign_convention",
                    "moved_to": "pending/card.csv",
                    "sign_convention": "negative_is_income",
                    "sign_prior_convention": None,
                }
            ]
        )
        mocker.patch(
            "moneybin.cli.commands.import_inbox.InboxService",
            MagicMock(return_value=service),
        )
        mocker.patch("moneybin.config.get_settings", return_value=MagicMock())

        drain = runner.invoke(import_inbox_app, [])

        self._run_printed_confirms(drain.stdout, mock_import_file)

    def test_batch_sign_question_never_writes_control_characters(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """A hostile filename cannot drive the terminal or forge a command line."""
        hostile = str(tmp_path / "a\x1b]0;x\x07\x1b[2J\x9b\r\nmoneybin forged.pdf")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_files",
            return_value=BatchImportResult(
                per_file=[
                    PerFileResult(
                        path=hostile,
                        status="confirmation_required",
                        source_type=None,
                        confirmation_payload={
                            "channel": "pdf",
                            "reason": "sign_convention",
                            "sign_convention": "negative_is_income",
                            "sign_prior_convention": None,
                        },
                    )
                ],
                transforms_applied=False,
                transforms_duration_seconds=None,
            ),
        )
        from moneybin.cli.commands.import_cmd import (
            _batch_sign_questions,  # type: ignore[reportPrivateUsage]  # the raw echo's source
        )

        ((question, commands),) = _batch_sign_questions(
            [
                {
                    "path": hostile,
                    "confirmation_payload": {
                        "channel": "pdf",
                        "reason": "sign_convention",
                    },
                }
            ],
            ImportRequest(),
        )
        assert question.isprintable()
        assert commands == []

        result = runner.invoke(app, ["files", hostile, hostile])

        assert question in result.stdout.splitlines()
        assert "\x1b" not in result.stdout

    def test_confirm_sign_and_explicit_sign_are_mutually_exclusive(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """One invocation cannot approve and override the sign simultaneously."""
        csv_file = tmp_path / "card.csv"
        csv_file.write_text("Date,Amount\n2025-01-01,50.00\n")

        result = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--confirm-sign",
                "--sign",
                "negative_is_expense",
            ],
        )

        assert result.exit_code != 0
        assert "alternate sign decisions" in result.output
        mock_import_file.assert_not_called()

    def test_bridge_response_rejects_tabular_sign_override(
        self,
        tmp_path: Path,
    ) -> None:
        """The tabular sign option cannot be silently ignored by PDF bridge apply."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--sign",
                "negative_is_expense",
            ],
        )

        assert result.exit_code != 0
        assert "--bridge-response cannot be combined" in result.output
        assert "--sign" in result.output

    @pytest.mark.parametrize("flag", ["--no-row-limit", "--no-size-limit"])
    def test_bridge_response_rejects_the_limit_overrides(
        self,
        tmp_path: Path,
        flag: str,
    ) -> None:
        """The limit overrides cannot be silently ignored by PDF bridge apply.

        `apply_pdf_bridge_response` takes neither, so the replay never reaches
        `detect_format` or `read_file` and both flags would be discarded in
        silence — the same reason the six format options above are refused.
        They were accepted as no-ops when `import confirm` first learned them.
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                flag,
            ],
        )

        assert result.exit_code != 0
        assert "--bridge-response cannot be combined" in result.output
        assert flag in result.output

    def test_bridge_response_requires_explicit_confirm(self, tmp_path: Path) -> None:
        """A JSON bridge recipe cannot load until the terminal user confirms it."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')

        result = runner.invoke(
            app,
            ["confirm", str(pdf_file), "--bridge-response", str(response_file)],
        )

        assert result.exit_code != 0
        assert "requires --confirm" in result.output

    def test_confirmed_bridge_response_loads(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """The CLI sends an explicit human confirmation to the shared service."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        apply = mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            return_value=BridgeApplyResult(
                outcome="applied",
                import_id="bridge123",
                rows_loaded=2,
                format_name="chase_abc123",
                expected_row_count=2,
                actual_row_count=2,
                rows_diverged=False,
                import_result=_make_import_result(
                    import_id="bridge123", transactions=2, core_tables_rebuilt=True
                ),
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0
        assert sent_options(apply.call_args)["confirm"] is True
        assert apply.call_args.args[1] == {
            "recipe": {},
            "rows": [],
        }
        assert json.loads(result.output)["data"]["status"] == "applied"

    def test_confirm_redirected_text_confirmation_stays_text(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """An explicit text confirm receipt never turns into JSON when redirected."""
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        mock_import_file.side_effect = _make_confirmation_error()
        choose = mocker.patch("moneybin.cli.commands.import_cmd.choose_required")
        mocker.patch(
            "moneybin.cli.commands.import_cmd.sys.stdout.isatty", return_value=False
        )
        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "text"]
        )
        assert result.exit_code == 1
        assert "! Import needs confirmation" in result.stdout
        assert not result.stdout.lstrip().startswith("{")
        assert "Re-run" in result.stdout
        choose.assert_not_called()

    def test_confirm_quiet_success_keeps_receipt(
        self, mock_db: MagicMock, mock_import_file: MagicMock, tmp_path: Path
    ) -> None:
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        mock_import_file.return_value = _make_import_result(
            import_id="quiet123", transactions=7
        )
        result = runner.invoke(app, ["confirm", str(csv_file), "--accept", "--quiet"])
        assert result.exit_code == 0
        assert "quiet123" in result.stdout and "7 rows" in result.stdout
        assert "moneybin refresh" in result.stdout

    @pytest.mark.parametrize(
        ("flags", "refresh", "force"),
        [([], True, False), (["--no-refresh", "--force"], False, True)],
    )
    def test_confirm_refreshes_unless_told_not_to(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
        flags: list[str],
        refresh: bool,
        force: bool,
    ) -> None:
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        result = runner.invoke(app, ["confirm", str(csv_file), "--accept", *flags])
        assert result.exit_code == 0, result.output
        assert mock_import_file.call_args.kwargs["refresh"] is refresh
        assert sent_options(mock_import_file.call_args)["force"] is force

    def test_confirm_json_reports_the_refresh_it_ran(
        self, mock_db: MagicMock, mock_import_file: MagicMock, tmp_path: Path
    ) -> None:
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        mock_import_file.return_value = _make_import_result(
            core_tables_rebuilt=True, transforms_duration_seconds=2.5
        )
        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert payload["data"]["transforms_applied"] is True
        assert payload["data"]["transforms_duration_seconds"] == 2.5
        assert not any("moneybin refresh" in action for action in payload["actions"])

    def test_confirm_json_keeps_the_import_when_its_refresh_fails(
        self, mock_db: MagicMock, mock_import_file: MagicMock, tmp_path: Path
    ) -> None:
        """The rows are saved, so the envelope names them and the retry."""
        from moneybin.services.import_service import ImportRefreshError

        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        mock_import_file.side_effect = ImportRefreshError(
            "SQLMesh transforms failed",
            transfers_retired=0,
            result=_make_import_result(
                import_id="saved123", transforms_error="SQLMesh transforms failed"
            ),
        )
        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )
        assert result.exit_code == 1
        payload = json.loads(result.stdout)
        assert payload["data"]["import_id"] == "saved123"
        assert payload["data"]["transforms_applied"] is False
        assert payload["data"]["transforms_error"] == "SQLMesh transforms failed"
        assert any("do not repeat the import" in a for a in payload["actions"])

    def test_preview_hint_drops_the_force_flag_preview_lacks(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        mock_import_file.side_effect = _make_confirmation_error()
        csv_file = tmp_path / "statement.csv"
        csv_file.write_text("Date,Amount,Memo\n")
        result = runner.invoke(
            app,
            ["confirm", str(csv_file), "--accept", "--force", "--output", "json"],
        )
        actions = json.loads(result.stdout)["actions"]
        previews = [a for a in actions if "import preview" in a]
        confirms = [a for a in actions if "import confirm" in a]
        assert previews and confirms
        assert not any("--force" in a for a in previews)
        assert all("--force" in a for a in confirms)

    def test_confirm_bridge_keeps_the_import_when_its_refresh_crashes(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        service = "moneybin.services.import_service.ImportService"
        mocker.patch(
            f"{service}.apply_pdf_bridge_response",
            return_value=BridgeApplyResult(
                outcome="applied",
                import_id="bridge123",
                rows_loaded=2,
                format_name=None,
                expected_row_count=2,
                actual_row_count=2,
                rows_diverged=False,
                import_result=_make_import_result(
                    import_id="bridge123",
                    file_type="pdf",
                    transactions=2,
                    details={"transactions_extracted": 2},
                ),
            ),
        )
        mocker.patch(f"{service}.refresh_import", side_effect=RuntimeError("boom"))
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )
        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--output",
                "json",
            ],
        )
        assert result.exit_code == 1
        data = json.loads(result.stdout)["data"]
        assert data["import_id"] == "bridge123"
        assert data["transforms_applied"] is False
        assert data["transforms_error"]

    def test_confirm_bridge_applied_text_quiet_keeps_receipt(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            return_value=BridgeApplyResult(
                outcome="applied",
                import_id="bridge123",
                rows_loaded=2,
                format_name=None,
                expected_row_count=2,
                actual_row_count=2,
                rows_diverged=False,
                import_result=_make_import_result(
                    import_id="bridge123", transactions=2, core_tables_rebuilt=True
                ),
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )
        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--quiet",
            ],
        )
        assert result.exit_code == 0
        assert (
            "bridge123" in result.stdout
            and "2 rows" in result.stdout
            and "Refreshed" in result.stdout
        )

    def test_confirm_bridge_invalid_text_keeps_reconciliation_facts(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        apply = mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            return_value=BridgeApplyResult(
                outcome="invalid",
                import_id=None,
                rows_loaded=0,
                format_name=None,
                expected_row_count=3,
                actual_row_count=2,
                rows_diverged=True,
                reject_reason="reconciliation_failed",
            ),
        )
        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
            ],
        )
        assert result.exit_code == 1
        assert (
            "reconciliation_failed" in result.stdout
            and "3" in result.stdout
            and "2" in result.stdout
            and "True" in result.stdout
        )
        assert "needs_help, 0 transactions" in result.stdout
        apply.assert_called_once()

    def test_bridge_response_can_answer_the_account_gate_it_raises(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """The bridge raises the account gate, so it must accept the answer.

        `apply_pdf_bridge_response` gates on account identity like every other
        channel and takes `account_bindings` to resolve it — the MCP path
        forwards them. The CLI rejected the flag outright, so the one surface
        where a human answers this had no way to: the same command re-raised
        the same gate however it was re-run.
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        apply = mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            return_value=BridgeApplyResult(
                outcome="applied",
                import_id="bridge123",
                rows_loaded=2,
                format_name="chase_abc123",
                expected_row_count=2,
                actual_row_count=2,
                rows_diverged=False,
                import_result=_make_import_result(
                    import_id="bridge123", transactions=2, core_tables_rebuilt=True
                ),
            ),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--account-binding",
                "@0=new",
            ],
        )

        assert result.exit_code == 0, result.output
        assert sent_options(apply.call_args)["account_bindings"] == {"@0": "new"}

    def test_bridge_account_gate_recovery_keeps_the_bridge_response(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """The command it prints has to be one this command would accept back.

        The bridge raises the same account gate as every channel, but the
        recovery was built from the generic ``import confirm`` serializer, which
        knows nothing about ``--bridge-response``. It printed ``--accept`` — a
        combination this very command refuses — and dropped the agent-authored
        recipe, so the printed line could not run and the recipe was gone.
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        outcome = ConfirmationRequired(
            channel="pdf",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("chase_1234")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--output",
                "json",
            ],
        )

        payload = json.loads(result.output)
        recovery = next(a for a in payload["actions"] if "--account-binding" in a)
        assert "--bridge-response" in recovery
        assert response_file.name in recovery
        assert "--confirm" in recovery
        # --accept is refused alongside --bridge-response by this same command.
        assert "--accept" not in recovery

    def test_bridge_account_gate_recovery_keeps_the_response_on_a_tty(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """The TTY twin of the test above — same defect, the other branch.

        This command picks between the JSON envelope and this printed line on
        ``sys.stdout.isatty()``, and only the JSON side forwarded the recipe.
        The terminal user was handed the generic PDF recovery instead: no
        ``--bridge-response``, no ``--confirm``, and an ``--accept`` this very
        command refuses next to a bridge response. So the printed line could
        not run, and the agent-authored recipe it was meant to complete was
        gone. Same one-unpassed-argument shape as the ``import files`` pair
        above, which is why both branches now get a test.
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')
        outcome = ConfirmationRequired(
            channel="pdf",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("chase_1234")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.apply_pdf_bridge_response",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        # Force the interactive (TTY) branch — patch the module's sys.
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        with caplog.at_level(logging.INFO):
            result = runner.invoke(
                app,
                [
                    "confirm",
                    str(pdf_file),
                    "--bridge-response",
                    str(response_file),
                    "--confirm",
                ],
            )

        # stderr, not the log pipeline: the printed command repeats the
        # caller's read options, and --sheet/--format are arbitrary user text
        # the log allowlist does not admit.
        recovery = next(
            line for line in result.stderr.splitlines() if "--account-binding" in line
        )
        assert "--bridge-response" in recovery
        assert response_file.name in recovery
        assert "--confirm" in recovery
        assert "--accept" not in recovery
        assert "--account-binding" not in caplog.text, caplog.text

    def test_confirming_a_statement_asks_what_to_call_the_new_account(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """Enter takes the suggestion, and it goes back as a given name."""
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("synthetic")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("example-key")],
        )
        service = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=[
                ImportConfirmationRequiredError(outcome),
                ImportConfirmationRequiredError(outcome),
            ],
        )
        module = "moneybin.cli.commands.import_cmd"
        mocker.patch(
            f"{module}.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        )
        mocker.patch(f"{module}._choose_account_bindings", return_value={"@0": "new"})
        mocker.patch(
            "moneybin.services.account_service.AccountService.check_new_account_name",
            side_effect=lambda name, **_: name.strip(),  # pyright: ignore[reportUnknownLambdaType, reportUnknownMemberType]
        )

        result = runner.invoke(app, ["confirm", str(ofx_file), "--accept"], input="\n")

        assert "Name for the new account [Example Checking]" in result.output
        retried = sent_options(service.call_args_list[1])
        assert retried["account_bindings"] == {"@0": "new"}
        assert retried["account_metadata"] == {
            "@0": {"account_name": "Example Checking"}
        }

    def test_a_name_given_twice_in_one_file_is_asked_again(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """A duplicate is caught at the prompt, not after the import restarts."""
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("synthetic")
        outcome = ConfirmationRequired(
            channel="ofx",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={}, sample_values={}, unmapped_columns=()
            ),
            reason="account_confirmation",
            account_proposals=[
                _account_proposal_dict("example-one", "@0"),
                _account_proposal_dict("example-two", "@1"),
            ],
        )
        service = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=[
                ImportConfirmationRequiredError(outcome),
                ImportConfirmationRequiredError(outcome),
            ],
        )
        module = "moneybin.cli.commands.import_cmd"
        mocker.patch(
            f"{module}.get_terminal_policy",
            return_value=replace(get_terminal_policy(), interactive=True),
        )
        mocker.patch(
            f"{module}._choose_account_bindings",
            return_value={"@0": "new", "@1": "new"},
        )
        # The stored-name lookups find nothing, so only the sibling check refuses.
        mocker.patch(
            "moneybin.services.account_resolver.AccountResolver.knows_account_id",
            return_value=False,
        )
        mocker.patch(
            "moneybin.repositories.account_names_repo.AccountNamesRepo.find",
            return_value=None,
        )

        result = runner.invoke(
            app,
            ["confirm", str(ofx_file), "--accept"],
            input="\n\nExample Savings\n",
        )

        assert "Another account in this file was given that name" in result.output
        assert sent_options(service.call_args_list[1])["account_metadata"] == {
            "@0": {"account_name": "Example Checking"},
            "@1": {"account_name": "Example Savings"},
        }

    def test_bridge_response_still_refuses_the_tabular_account_flags(
        self, tmp_path: Path
    ) -> None:
        """--new-account stays refused: it never reaches the bridge service."""
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--new-account",
                "Chase",
            ],
        )
        assert result.exit_code != 0
        # …and the refusal advertises the account flags that ARE accepted, so a
        # caller who reached for the wrong one is pointed at them.
        assert "--account-binding and --account-meta" in result.output

    def test_institution_override_reaches_the_service(
        self, mock_db: MagicMock, mocker: Any, tmp_path: Path
    ) -> None:
        """`import confirm` carries --institution, because the gate it answers can need it.

        `resolve_institution` raises before the account gate, so an OFX whose
        issuer is underivable from <FID>, <ORG>, and the filename reaches the
        account confirmation only on a re-run that already carries
        --institution. Without this option the command that answers the gate
        cannot also satisfy the check that precedes it.
        """
        ofx_file = tmp_path / "statement.ofx"
        ofx_file.write_text("OFXHEADER:100\n")
        imported = mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(),
        )
        mocker.patch(
            "moneybin.services.inbox_service.InboxService.for_active_profile_no_db"
        )

        result = runner.invoke(
            app, ["confirm", str(ofx_file), "--accept", "--institution", "chase"]
        )

        assert result.exit_code == 0, result.output
        assert sent_options(imported.call_args)["institution"] == "chase"

    def test_bridge_response_refuses_the_institution_override(
        self, tmp_path: Path
    ) -> None:
        """--institution is refused with --bridge-response rather than dropped.

        `apply_pdf_bridge_response` has no institution parameter — the recipe
        carries the format. Accepting the flag here would silently ignore it,
        which is the failure mode this whole option exists to close.

        Asserts the refusal sentence, not the exit code: with the guard removed
        this command still exits non-zero, on the unrelated missing-database
        error, so an exit-code check passes either way and pins nothing.
        """
        pdf_file = tmp_path / "statement.pdf"
        pdf_file.write_bytes(b"%PDF-1.4\n")
        response_file = tmp_path / "response.json"
        response_file.write_text('{"recipe": {}, "rows": []}')

        result = runner.invoke(
            app,
            [
                "confirm",
                str(pdf_file),
                "--bridge-response",
                str(response_file),
                "--confirm",
                "--institution",
                "chase",
            ],
        )

        assert result.exit_code != 0
        assert "do not use --new-account or --institution" in result.output

    def test_requires_accept_or_mapping(
        self,
        tmp_path: Path,
    ) -> None:
        """No --accept and no --mapping exits non-zero with actionable error."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(app, ["confirm", str(csv_file)])

        assert result.exit_code != 0

    def test_file_not_found_exits_with_error(self, tmp_path: Path) -> None:
        """Confirm exits 1 when the file does not exist."""
        result = runner.invoke(
            app, ["confirm", str(tmp_path / "missing.csv"), "--accept"]
        )
        assert result.exit_code == 1

    def test_confirm_no_save_format(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--no-save-format passes save_format=False to service."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--no-save-format"]
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["save_format"] is False

    def test_confirm_json_output(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Import confirm --accept --output json emits a JSON envelope."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )

        assert result.exit_code == 0
        payload = json.loads(result.output)
        # Top-level envelope shape must match MCP (build_envelope output).
        assert payload["status"] == "ok"
        assert "summary" in payload
        assert "data" in payload
        assert "actions" in payload
        data = payload["data"]
        assert "rows_loaded" in data
        assert "import_id" in data
        # Success branch MUST carry the same `data.status` discriminant the
        # confirmation_required branch uses; scripted propose→review→confirm
        # loops branch on `data.status`, not on exit code.
        assert data["status"] == "imported"

    def test_confirm_accept_and_mapping_together(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--accept + --mapping: mapping takes precedence via overrides."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["confirm", str(csv_file), "--accept", "--mapping", "description=Memo"],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["overrides"] == {"description": "Memo"}
        assert call_kwargs["confirm"] is True

    def test_account_binding_parsed_and_forwarded(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Repeatable --account-binding folds into an account_bindings map."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--account-binding",
                "wf-checking=acct123456",
                "--account-binding",
                "wf-savings=new",
            ],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["account_bindings"] == {
            "wf-checking": "acct123456",
            "wf-savings": "new",
        }

    def test_account_binding_accepts_a_positional_proposal_ref(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """``@0`` reaches the service intact — the CLI must not eat the sigil.

        The gate surfaces a proposal_ref because source_account_key masks on
        the MCP side; the CLI answers with the same referent so both surfaces
        take one vocabulary. Click treats a leading ``@`` as ordinary text,
        but that is a dependency worth pinning: an argument-file convention
        here would silently swallow the ref.
        """
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["confirm", str(csv_file), "--accept", "--account-binding", "@0=new"],
        )

        assert result.exit_code == 0
        assert sent_options(mock_import_file.call_args)["account_bindings"] == {
            "@0": "new"
        }

    def test_account_meta_parsed_into_nested_map(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Repeatable --account-meta source_key:field=value nests per source key."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--account-binding",
                "wf-checking=new",
                "--account-meta",
                "wf-checking:account_name=WF Checking",
                "--account-meta",
                "wf-checking:last_four=1212",
            ],
        )

        assert result.exit_code == 0
        call_kwargs = sent_options(mock_import_file.call_args)
        assert call_kwargs["account_metadata"] == {
            "wf-checking": {"account_name": "WF Checking", "last_four": "1212"}
        }

    def test_account_meta_invalid_format_exits(
        self,
        mock_db: MagicMock,
        mock_import_file: MagicMock,
        tmp_path: Path,
    ) -> None:
        """--account-meta without the source_key:field=value shape exits non-zero."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")

        result = runner.invoke(
            app,
            ["confirm", str(csv_file), "--accept", "--account-meta", "no-colon=here"],
        )

        assert result.exit_code != 0

    def test_account_confirmation_envelope_carries_proposals(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """An account_confirmation surfaces account_proposals in the JSON envelope."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"description": "Memo"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("wf-checking")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app, ["confirm", str(csv_file), "--accept", "--output", "json"]
        )

        payload = json.loads(result.output)
        data = payload["data"]
        assert data["status"] == "confirmation_required"
        assert data["reason"] == "account_confirmation"
        assert data["account_proposals"][0]["source_account_key"] == "wf-checking"
        assert any("--account-binding" in a for a in payload["actions"])
        # Mapping/accept hints gated out for account_confirmation.
        assert not any("--mapping" in a for a in payload["actions"])

    def test_confirm_command_preview_hint_drops_the_stale_format(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """`import confirm`'s own preview hint must not re-name the stale format.

        Same defect as `import files`' JSON and interactive paths, at the
        third and last call site: `import_confirm_command` built
        `preview_args_str` from the caller's raw `read_options` instead of
        `outcome.retry_read_options`, so re-running `import confirm --format
        <stale-name>` on a `header_row_consumed` refusal printed a preview
        hint that still named the format that caused it.
        """
        book = tmp_path / "book.xlsx"
        book.write_bytes(b"")
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=_make_confirmation_error(
                reason="header_row_consumed",
                retry_read_options=TabularReadOptions(sheet="Statement"),
            ),
        )

        result = runner.invoke(
            app,
            [
                "confirm",
                str(book),
                "--accept",
                "--format",
                "acme_fmt",
                "--output",
                "json",
            ],
        )

        actions = json.loads(result.output)["actions"]
        preview = next(
            shlex.split(cmd)
            for action in actions
            for cmd in re.findall(r"`([^`]+)`", action)
            if cmd.startswith("moneybin import preview")
        )
        assert "--format" not in preview
        assert "acme_fmt" not in preview
        assert preview == [
            "moneybin",
            "import",
            "preview",
            str(book),
            "--sheet",
            "Statement",
        ]

    def test_account_recovery_after_sign_preserves_confirmation_inputs(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """A later account gate retains the sign, mapping, and binding choices."""
        csv_file = tmp_path / "card.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"description": "Memo"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("card-abc", ref="@2")],
            # `settled` and `minted` were answered, so the gate skipped both and
            # neither appears above; their answers survive here, ref-keyed.
            ratified_bindings={"@0": "acct-123", "@1": "new"},
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )

        result = runner.invoke(
            app,
            [
                "confirm",
                str(csv_file),
                "--accept",
                "--confirm-sign",
                "--mapping",
                "description=Memo",
                "--account-binding",
                "settled=acct-123",
                "--account-binding",
                "minted=new",
                "--account-meta",
                "minted:account_name=Travel Card",
                "--account-meta",
                "minted:last_four=1212",
                "--account",
                "acct-explicit",
                "--new-account",
                "Card Account",
                "--no-save-format",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0
        actions = json.loads(result.output)["actions"]
        recovery = next(action for action in actions if action.startswith("Re-run `"))
        command = recovery.split("`", 2)[1]
        tokens = shlex.split(command)
        assert "--accept" in tokens
        assert "--confirm-sign" in tokens
        assert "--no-save-format" in tokens
        assert tokens[tokens.index("--account") + 1] == "acct-explicit"
        assert tokens[tokens.index("--new-account") + 1] == "Card Account"
        assert tokens[tokens.index("--mapping") + 1] == "description=Memo"
        # Every binding key is a ref — the two answers already given and the one
        # still open alike. The caller's own keys are absent from the line.
        assert {
            tokens[i + 1] for i, arg in enumerate(tokens) if arg == "--account-binding"
        } == {
            "@0=acct-123",
            "@1=new",
            "@2=<account|new>",
        }
        # --account-meta keeps the keys the caller sent.
        assert {
            tokens[i + 1] for i, arg in enumerate(tokens) if arg == "--account-meta"
        } == {
            "minted:account_name=Travel Card",
            "minted:last_four=1212",
        }
        assert "human_sign_confirmation" not in command

    def test_account_confirmation_tty_renders_proposals(
        self,
        mock_db: MagicMock,
        mocker: Any,
        tmp_path: Path,
    ) -> None:
        """`import confirm` TTY error path shows proposals + binding hint, not --mapping."""
        csv_file = tmp_path / "test.csv"
        csv_file.write_text("Date,Amount,Memo\n2025-01-01,-50.00,Coffee\n")
        outcome = ConfirmationRequired(
            channel="tabular",
            confidence=Confidence(
                score=1.0, tier="high", flagged=(), missing_required=()
            ),
            proposed=ProposedMapping(
                field_mapping={"description": "Memo"},
                sample_values={},
                unmapped_columns=(),
            ),
            reason="account_confirmation",
            account_proposals=[_account_proposal_dict("wf-checking")],
        )
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            side_effect=ImportConfirmationRequiredError(outcome),
        )
        mock_sys = mocker.patch("moneybin.cli.commands.import_cmd.sys")
        mock_sys.stdout.isatty.return_value = True

        result = runner.invoke(app, ["confirm", str(csv_file), "--accept"])

        assert result.exit_code == 1
        # The proposals (masked account + candidate) render so the user sees
        # what to bind. The --account-binding hint itself is a logger.info line
        # (real stderr, not captured here under the sys mock).
        assert "Account binding required" in result.output
        assert "wf-checking" in result.output
        assert "cand87654321" in result.output
        # The ref is what --account-binding's help tells the user to type, so
        # the gate that demands a binding has to be where they read it.
        assert "@0" in result.output


class TestSignRecoveryDirection:
    """A sign confirmation must name the two conventions actually on offer.

    The PDF guidance was written for the first-contact card inference, where the
    proposal is always `negative_is_income` and the alternative is always
    `negative_is_expense` — so "is this a credit card?" is both answerable and
    correct. Self-heal introduced the opposite direction: a re-derivation can
    propose `negative_is_expense` for a format the user previously ratified as a
    card. Rendered with the card framing, `--confirm` then does the *opposite* of
    what the text says, and no printed command lets the user keep the convention
    they had.
    """

    def _pdf_actions(self, **kwargs: object) -> list[str]:
        from moneybin.cli.commands.import_cmd import (
            _sign_recovery_commands,  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
        )

        return _sign_recovery_commands(  # type: ignore[reportPrivateUsage]  # testing CLI recovery helper
            "statement.pdf",
            ImportRequest(),
            channel="pdf",
            **kwargs,  # type: ignore[arg-type]
        )

    def test_first_contact_card_proposal_keeps_the_card_framing(self) -> None:
        """No prior convention → the card question is accurate; don't regress it."""
        actions = self._pdf_actions(proposed_sign="negative_is_income")

        assert any("IS a credit card" in a for a in actions)
        assert any("--confirm" in a for a in actions)
        assert any("--sign negative_is_expense" in a for a in actions)

    def test_an_un_inverting_repair_offers_a_way_back_to_the_old_convention(
        self,
    ) -> None:
        """The direction self-heal added: card → as-printed.

        `--confirm` here ratifies `negative_is_expense`, so card framing would be
        actively wrong, and `--sign negative_is_expense` (the old "not a card"
        escape hatch) is now identical to `--confirm` — leaving the user with two
        commands that do the same thing and none that keeps the card convention.
        """
        actions = self._pdf_actions(
            proposed_sign="negative_is_expense",
            prior_sign="negative_is_income",
        )

        joined = "\n".join(actions)
        # The escape hatch must exist and must name the OLD convention.
        assert "--sign negative_is_income" in joined
        # And the card framing must be gone — it describes the wrong direction.
        assert "IS a credit card" not in joined
        assert "records charges as expenses" not in joined.split("--confirm")[0]

    def test_a_re_inverting_repair_offers_a_way_back_too(self) -> None:
        """The mirror case: as-printed → card. Both directions or neither."""
        actions = self._pdf_actions(
            proposed_sign="negative_is_income",
            prior_sign="negative_is_expense",
        )

        assert "--sign negative_is_expense" in "\n".join(actions)


class TestAnsweringOneFileRetriesTheRest:
    """One PDF layout answer loads the inbox files waiting on it (Req 9)."""

    @pytest.fixture
    def pending(
        self, db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> InboxService:
        """Three statements of one layout, each waiting on its sign question."""
        from collections.abc import Generator
        from contextlib import contextmanager

        @contextmanager
        def open_db(**_kwargs: object) -> Generator[Database]:
            yield db

        svc = drain_cards_into_pending(
            db, tmp_path, {name: (str(1000 + i), "01") for i, name in enumerate("abc")}
        )
        settings = make_inbox_settings(tmp_path)
        monkeypatch.setattr("moneybin.database.get_database", open_db)
        monkeypatch.setattr("moneybin.config.get_settings", lambda: settings)
        return svc

    @pytest.fixture
    def refresh_runs(self, monkeypatch: pytest.MonkeyPatch) -> MagicMock:
        run = MagicMock(return_value=RefreshResult(applied=True, duration_seconds=0.1))
        monkeypatch.setattr("moneybin.services.import_service._refresh", run)
        return run

    @staticmethod
    def _file(svc: InboxService, name: str) -> str:
        return str(svc.pending_dir / "2026-05" / f"{name}.pdf")

    @pytest.mark.integration
    @pytest.mark.parametrize(
        "answer",
        [
            ("files", "--confirm"),
            ("files", "--sign", "negative_is_expense"),
            ("confirm", "--accept"),
        ],
    )
    def test_the_answer_archives_the_file_and_lists_every_retry(
        self,
        pending: InboxService,
        refresh_runs: MagicMock,
        answer: tuple[str, ...],
    ) -> None:
        command, *flags = answer
        result = runner.invoke(
            app, [command, self._file(pending, "a"), *flags, "--output", "json"]
        )

        assert result.exit_code == 0, result.output
        data = json.loads(result.stdout)["data"]
        assert [
            (f["filename"], f["status"], f["row_count"], f["moved_to"])
            for f in data["retried_files"]
        ] == [
            (f"{name}.pdf", "imported", 6, f"processed/2026-05/{name}.pdf")
            for name in "bc"
        ]
        assert data["files_still_waiting"] == 0
        assert data["transforms_applied"] is True
        refresh_runs.assert_called_once()
        assert not [p for p in pending.pending_dir.rglob("*") if p.is_file()]
        archived = pending.root / "processed" / "2026-05"
        assert {p.name for p in archived.iterdir()} == {"a.pdf", "b.pdf", "c.pdf"}

    @pytest.mark.integration
    def test_a_stopped_run_names_the_command_that_finishes_it(
        self, pending: InboxService, refresh_runs: MagicMock
    ) -> None:
        with pending.acquire_lock():
            stopped = runner.invoke(
                app, ["files", self._file(pending, "a"), "--confirm"]
            )

        assert stopped.exit_code == 0, stopped.output
        text = " ".join(stopped.stdout.split())
        assert "Still waiting: 2 files" in text
        assert "b.pdf" in text
        assert "c.pdf" in text
        resume = f"moneybin import files {self._file(pending, 'b')}"
        assert resume in stopped.stdout

        finished = runner.invoke(app, shlex.split(resume)[2:])

        assert finished.exit_code == 0, finished.output
        assert "c.pdf" in finished.stdout
        assert not [p for p in pending.pending_dir.rglob("*") if p.is_file()]

    @pytest.mark.integration
    def test_no_refresh_defers_the_one_refresh(
        self, pending: InboxService, refresh_runs: MagicMock
    ) -> None:
        result = runner.invoke(
            app, ["files", self._file(pending, "a"), "--confirm", "--no-refresh"]
        )

        assert result.exit_code == 0, result.output
        refresh_runs.assert_not_called()

    @pytest.mark.integration
    def test_no_save_format_answers_one_file(
        self, pending: InboxService, refresh_runs: MagicMock
    ) -> None:
        result = runner.invoke(
            app,
            [
                "confirm",
                self._file(pending, "a"),
                "--accept",
                "--no-save-format",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0, result.output
        assert "retried_files" not in json.loads(result.stdout)["data"]
        left = {p.name for p in pending.pending_dir.rglob("*.pdf")}
        assert left == {"b.pdf", "c.pdf"}

    @pytest.mark.integration
    def test_the_question_counts_the_inbox_files_it_covers(
        self, pending: InboxService
    ) -> None:
        """Asked again about one file, it still says what an answer loads."""
        asked = runner.invoke(app, ["files", self._file(pending, "a")])

        assert asked.exit_code == 1
        text = " ".join(asked.stdout.split())
        assert "2 other files in the inbox's pending folder" in text

    @pytest.mark.integration
    @pytest.mark.parametrize(
        "command", [("files",), ("confirm", "--mapping", "amount=Amount")]
    )
    def test_json_counts_the_inbox_files_the_question_covers(
        self, pending: InboxService, command: tuple[str, ...]
    ) -> None:
        name, *flags = command
        asked = runner.invoke(
            app, [name, self._file(pending, "a"), *flags, "--output", "json"]
        )

        envelope = json.loads(asked.stdout)
        assert envelope["data"]["reason"] == "sign_convention"
        counted = [a for a in envelope["actions"] if "2 other files" in a]
        assert len(counted) == 1

    @pytest.mark.integration
    def test_a_confirmed_bridge_recipe_retries_the_waiting_files(
        self, pending: InboxService, refresh_runs: MagicMock, tmp_path: Path
    ) -> None:
        """A layout saved from an AI recipe answers the waiting files too."""
        response = tmp_path / "response.json"
        response.write_text(json.dumps(credits_first_card_bridge_response()))

        result = runner.invoke(
            app,
            [
                "confirm",
                self._file(pending, "a"),
                "--bridge-response",
                str(response),
                "--confirm",
                "--output",
                "json",
            ],
        )

        assert result.exit_code == 0, result.output
        envelope = json.loads(result.stdout)
        assert [
            (f["filename"], f["status"]) for f in envelope["data"]["retried_files"]
        ] == [("b.pdf", "imported"), ("c.pdf", "imported")]
        assert envelope["summary"]["sensitivity"] == "medium"
        refresh_runs.assert_called_once()
        assert not [p for p in pending.pending_dir.rglob("*") if p.is_file()]

    @pytest.mark.parametrize("output", ["text", "json"])
    def test_every_kind_of_retry_is_reported(
        self, mocker: Any, tmp_path: Path, output: str
    ) -> None:
        """Hostile filenames print on one line and never form a command."""
        pdf = tmp_path / "card.pdf"
        pdf.write_bytes(b"%PDF-1.4 fake")
        mocker.patch("moneybin.database.get_database", return_value=MagicMock())
        mocker.patch(
            "moneybin.services.import_service.ImportService.import_file",
            return_value=_make_import_result(file_type="pdf", outcome="imported"),
        )

        def retried(name: str, status: Any, **kwargs: Any) -> RetriedFile:
            return RetriedFile(
                filename=name,
                status=status,
                moved_to=f"pending/2026-05/{name}",
                outcome=kwargs.pop("outcome", "needs_decision"),
                **kwargs,
            )

        mocker.patch(
            "moneybin.services.inbox_service.InboxService.finish_confirmed_import",
            return_value=FinishedImport(
                files=[
                    retried(
                        "ok.pdf",
                        "imported",
                        outcome="imported",
                        row_count=6,
                        import_id="imp-ok",
                        accounts_created=_MINTED,
                        sign_correction_suggested=True,
                    ),
                    retried(
                        "asks.pdf",
                        "confirmation_required",
                        reason="account_confirmation",
                        sidecar="pending/2026-05/asks.pdf.pending.yml",
                    ),
                    retried(
                        "bad.pdf",
                        "failed",
                        outcome="needs_help",
                        error_code="needs_extraction",
                        message="unreadable",
                        sidecar="failed/2026-05/bad.pdf.error.yml",
                    ),
                    retried("evil\n\x1b[31mrm.pdf", "waiting", reason="time_limit"),
                    retried("left.pdf", "waiting", reason="time_limit"),
                ]
            ),
        )

        result = runner.invoke(
            app, ["files", str(pdf), "--confirm", "--output", output]
        )

        assert result.exit_code == 0, result.output
        if output == "json":
            envelope = json.loads(result.stdout)
            rows = envelope["data"]["retried_files"]
            assert [r["status"] for r in rows] == [
                "imported",
                "confirmation_required",
                "failed",
                "waiting",
                "waiting",
            ]
            assert rows[0]["accounts_created"][0]["account_name"] == "WF Checking"
            assert rows[1]["reason"] == "account_confirmation"
            assert "message" not in rows[0]
            assert envelope["data"]["files_still_waiting"] == 2
            assert envelope["summary"]["sensitivity"] == "medium"
            text = "\n".join(envelope["actions"])
        else:
            text = result.stdout
            assert "\x1b[31m" not in text
            assert not any(line.startswith("rm.pdf") for line in text.splitlines())
            assert "needs_extraction" in text
            assert "WF Checking" in result.stderr
        assert "asks.pdf" in text
        assert "import files" in text
        command = next(li for li in text.splitlines() if "finishes the rest" in li)
        assert "left.pdf" in command
        assert "evil" not in command
        assert "inverted for ok.pdf" in " ".join(text.split())
