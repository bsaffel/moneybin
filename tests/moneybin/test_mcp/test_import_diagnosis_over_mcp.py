"""The import tools explain a file that needs help exactly as the CLI does.

smart-import-recovery.md Requirements 12 to 16 and 24, over MCP. The cases and
their expected reasons belong to the CLI's tests; these compare against its result.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from fastmcp.server.elicitation import AcceptedElicitation, DeclinedElicitation
from pytest import LogCaptureFixture, MonkeyPatch

import moneybin.mcp.pdf_disclosure as disclosure_module
from moneybin.database import get_database
from moneybin.mcp.pdf_disclosure import DisclosureAnswer
from moneybin.mcp.tools.import_tools import (
    _choice_fields,  # pyright: ignore[reportPrivateUsage]  # no choice needs it yet
    _retried_fields,  # pyright: ignore[reportPrivateUsage]  # one shared formatter
    import_confirm,
    import_files,
    import_preview,
)
from moneybin.metrics.registry import IMPORT_NEEDS_HELP_TOTAL
from moneybin.services.import_diagnosis import ImportChoice, choices_for, diagnose
from moneybin.services.import_next_steps import ImportStep
from moneybin.services.inbox_service import FinishedImport, RetriedFile
from tests.moneybin.pdf_disclosure_helpers import mcp_host_ctx, use_mcp_host
from tests.moneybin.pdf_statement_fixtures import (
    CANARIES,
    CANARY_RECIPE,
    CANARY_ROWS,
    credits_first_card_bridge_response,
    write_canary_statement_pdf,
    write_credits_first_card_statement_pdf,
    write_debit_credit_statement_pdf,
)
from tests.moneybin.test_services.test_import_diagnosis import (
    _BAD_AMOUNT_CELLS,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _BAD_AMOUNT_CSV,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _BAD_DATE_CSV,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _BAD_DATE_XLSX,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _CANARY_CELLS,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _CASES,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _CORRUPT_OFX,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    _GOOD_CSV,  # pyright: ignore[reportPrivateUsage]  # the CLI's cases
    Writer,
    _files,  # pyright: ignore[reportPrivateUsage]  # runs `import files -o json`
)

pytestmark = pytest.mark.integration

_UNPLACED_CAUSE = "more columns than the layout has"


@pytest.fixture
def folder(consent_db: Path, tmp_path: Path, monkeypatch: MonkeyPatch) -> Path:
    """An isolated profile database and an empty folder for its files."""
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    use_mcp_host(monkeypatch, None)
    folder = tmp_path / "statements"
    folder.mkdir()
    return folder


def _wire(env: Any) -> dict[str, Any]:
    return json.loads(env.to_json())


def _explained(body: dict[str, Any]) -> dict[str, Any]:
    """The part of a preview or confirm result that explains the file."""
    if body["status"] == "error":
        return body["error"]["details"]
    return body["data"]


def _said(choices: list[dict[str, Any]]) -> list[tuple[str, str]]:
    return [(c["kind"], c["text"]) for c in choices]


def _unplaced_pdf(folder: Path) -> Path:
    return write_credits_first_card_statement_pdf(folder, unplaced_row=True)


def _transactions() -> int:
    with get_database(read_only=True) as db:
        row = db.execute("SELECT COUNT(*) FROM raw.tabular_transactions").fetchone()
    assert row is not None
    return row[0]


@pytest.mark.parametrize(
    ("write", "reason"),
    [pytest.param(case.values[0], case.values[1], id=case.id) for case in _CASES],
)
async def test_import_files_and_preview_explain_a_file_as_the_cli_does(
    folder: Path, write: Writer, reason: str
) -> None:
    source = write(folder)
    _, [cli] = _files(source)
    assert cli["diagnosis"]["reason"] == reason

    imported = _wire(await import_files([str(source)], refresh=False, force=True))
    previewed = _explained(_wire(await import_preview(str(source))))

    [row] = imported["data"]["files"]
    for result in (row, previewed):
        assert result["outcome"] == "needs_help"
        assert result["diagnosis"] == cli["diagnosis"]
        assert _said(result["choices"]) == _said(cli["choices"])


async def test_only_a_file_that_needs_help_is_explained(folder: Path) -> None:
    good, bad = _GOOD_CSV(folder), _BAD_AMOUNT_CSV(folder)

    body = _wire(await import_files([str(good), str(bad)], refresh=False))

    fine, failed = body["data"]["files"]
    assert (fine["diagnosis"], fine["choices"]) == (None, [])
    assert failed["diagnosis"]["rows"] == [
        {"row": 1, "cause": "the amount could not be read"}
    ]
    [told] = [a for a in body["actions"] if "choices" in a]
    assert "1 file(s)" in told


async def test_each_choice_names_the_tool_call_that_does_it(folder: Path) -> None:
    source = write_debit_credit_statement_pdf(folder)

    [row] = _wire(await import_files([str(source)], refresh=False))["data"]["files"]

    assert [(c["kind"], c["call"], c["command"]) for c in row["choices"]] == [
        ("download", "import_files(paths=['DOWNLOADED_FILE'])", None),
        ("ai_help", f"import_preview(file_path={str(source)!r})", None),
        ("leave", None, None),
    ]


def test_a_choice_no_tool_can_do_names_the_command() -> None:
    step = ImportStep("Do it in a terminal", ("import", "other", "a b.csv"))

    fields = _choice_fields(ImportChoice("leave", step))

    assert (fields["call"], fields["command"]) == (
        None,
        "moneybin import other 'a b.csv'",
    )


def test_a_file_retried_after_a_confirmed_layout_is_explained() -> None:
    diagnosis = diagnose("low_confidence")
    retried = RetriedFile(
        filename="a.pdf",
        status="failed",
        moved_to="failed/a.pdf",
        outcome="needs_help",
        diagnosis=diagnosis,
        choices=choices_for(diagnosis, "a.pdf", "pdf"),
    )

    [row] = _retried_fields(FinishedImport(files=[retried]))["retried_files"]

    assert row["diagnosis"] == diagnosis.to_dict()
    assert [c["kind"] for c in row["choices"]] == ["download", "ai_help", "leave"]


# ── The consent request ──────────────────────────────────────────────────────


@pytest.mark.parametrize("tool", ["import_files", "import_preview"])
async def test_the_relayed_request_names_the_unplaced_row(
    folder: Path, tool: str
) -> None:
    source = _unplaced_pdf(folder)

    env = await (
        import_files([str(source)], refresh=False)
        if tool == "import_files"
        else import_preview(str(source))
    )

    body = _wire(env)
    data = body["data"]
    result = data["files"][0] if tool == "import_files" else data
    [place] = result["diagnosis"]["rows"]
    assert place["cause"] == _UNPLACED_CAUSE
    named = f"page {place['page']}, line {place['line']}: {_UNPLACED_CAUSE}"
    asked = next(a for a in body["actions"] if "risk_statement" in a)
    assert named in asked
    assert "ANNUAL FEE" not in env.to_json()


@pytest.mark.parametrize("tool", ["import_files", "import_preview"])
@pytest.mark.parametrize("accept", [True, False])
async def test_the_prompt_and_what_follows_name_the_unplaced_row(
    folder: Path, monkeypatch: MonkeyPatch, tool: str, accept: bool
) -> None:
    answer = (
        AcceptedElicitation(data=DisclosureAnswer(accept=True))
        if accept
        else DeclinedElicitation()
    )
    elicit = AsyncMock(return_value=answer)
    use_mcp_host(monkeypatch, mcp_host_ctx(elicit=elicit), elicits=True)
    source = _unplaced_pdf(folder)

    env = await (
        import_files([str(source)], refresh=False)
        if tool == "import_files"
        else import_preview(str(source))
    )

    data = _wire(env)["data"]
    result = data["files"][0] if tool == "import_files" else data
    [place] = result["diagnosis"]["rows"]
    named = f"page {place['page']}, line {place['line']}: {_UNPLACED_CAUSE}"
    prompt = elicit.call_args.args[0]
    assert named in prompt
    assert "ANNUAL FEE" not in prompt
    assert ("ANNUAL FEE" in env.to_json()) is accept
    # A person who chose AI help is not asked to choose again.
    assert ("choices" in result and result["choices"] != []) is not accept


async def test_a_file_that_changes_under_a_remembered_consent_is_not_sent(
    folder: Path, monkeypatch: MonkeyPatch
) -> None:
    """The result explains the file it read, so it may not carry another one."""
    from moneybin.services.consent_service import ConsentService

    ctx = mcp_host_ctx()
    use_mcp_host(monkeypatch, ctx)
    with get_database(read_only=False) as db:
        ConsentService(db).grant_host_consent(
            host=disclosure_module.current_ai_host(ctx),
            approved_via="cli_prompt",
            actor="cli",
        )
    source = _unplaced_pdf(folder)
    real = disclosure_module.obtain_disclosure_consent

    async def _change_then_obtain(**kwargs: Any) -> Any:
        source.write_bytes(source.read_bytes() + b"\n% edited\n")
        return await real(**kwargs)

    monkeypatch.setattr(
        "moneybin.mcp.tools.import_tools.obtain_disclosure_consent",
        _change_then_obtain,
    )

    env = await import_files([str(source)], refresh=False)

    [row] = _wire(env)["data"]["files"]
    assert row["preview_id"] is None
    assert "ANNUAL FEE" not in env.to_json()
    assert any("changed" in a for a in env.actions)
    assert not any("was sent to" in a for a in env.actions)


# ── A rejected AI layout ─────────────────────────────────────────────────────


async def _consented_preview(source: Path) -> str:
    asked = _wire(await import_preview(str(source)))
    token = asked["data"]["consent_request"]["confirmation_token"]
    shown = _wire(await import_preview(str(source), confirmation_token=token))
    return shown["data"]["preview_id"]


async def test_a_rejected_ai_layout_is_explained_again_and_loads_nothing(
    folder: Path,
) -> None:
    source = write_canary_statement_pdf(folder)
    first = _explained(_wire(await import_preview(str(source))))
    preview_id = await _consented_preview(source)
    # A closing balance no layout can reach: the rows are read, and do not add up.
    anchors = [
        {**a, "pattern": r"Opening\s+Funds:\s+\$([\d,]+\.\d{2})"}
        if a["name"] == "closing_balance"
        else a
        for a in CANARY_RECIPE["metadata_anchors"]
    ]
    recipe = {**CANARY_RECIPE, "metadata_anchors": anchors}
    count = IMPORT_NEEDS_HELP_TOTAL.labels(
        file_type="pdf", reason="reconciliation_failed"
    )
    before = count._value.get()  # pyright: ignore[reportPrivateUsage]  # no public read

    body = _wire(
        await import_confirm(
            preview_id, bridge_response={"recipe": recipe, "rows": CANARY_ROWS}
        )
    )

    data = body["data"]
    assert first["diagnosis"]["reason"] == "metadata_incomplete"
    assert (data["outcome"], data["row_count"]) == ("needs_help", 0)
    assert data["diagnosis"]["reason"] == "reconciliation_failed"
    assert data["diagnosis"]["rows_read"] == 3
    assert [c["kind"] for c in data["choices"]] == ["download", "ai_help", "leave"]
    assert any("data.choices" in a for a in body["actions"])
    assert _transactions() == 0
    assert count._value.get() == before + 1  # pyright: ignore[reportPrivateUsage]  # no public read


async def test_a_rejected_ai_layout_names_the_row_it_could_not_place(
    folder: Path,
) -> None:
    source = _unplaced_pdf(folder)
    preview_id = await _consented_preview(source)
    response = credits_first_card_bridge_response()

    body = _wire(await import_confirm(preview_id, bridge_response=response))

    assert body["data"]["diagnosis"]["rows"][0]["cause"] == _UNPLACED_CAUSE
    assert "ANNUAL FEE" not in json.dumps(body)
    assert _transactions() == 0


async def test_confirming_a_file_none_of_whose_rows_load_explains_it(
    folder: Path,
) -> None:
    source = _BAD_AMOUNT_CSV(folder)
    _, [cli] = _files(source)
    preview_id = _wire(await import_preview(str(source)))["data"]["preview_id"]

    body = _wire(await import_confirm(preview_id, account_bindings={"@0": "new"}))

    details = body["error"]["details"]
    assert details["diagnosis"] == cli["diagnosis"]
    assert _said(details["choices"]) == _said(cli["choices"])


# ── Nothing from the file ────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("write", "canaries"),
    [
        pytest.param(_BAD_DATE_CSV, _CANARY_CELLS, id="csv-dates"),
        pytest.param(_BAD_DATE_XLSX, _CANARY_CELLS, id="excel"),
        pytest.param(
            _BAD_AMOUNT_CSV,
            tuple(c for c in _BAD_AMOUNT_CELLS if c != "Everyday"),
            id="csv-amounts",
        ),
        pytest.param(_CORRUPT_OFX, _CANARY_CELLS, id="ofx"),
        pytest.param(write_canary_statement_pdf, CANARIES, id="pdf"),
        pytest.param(_unplaced_pdf, ("ANNUAL FEE", "73.19"), id="pdf-unplaced"),
    ],
)
async def test_no_text_from_the_file_reaches_an_explanation_or_the_logs(
    folder: Path, caplog: LogCaptureFixture, write: Writer, canaries: tuple[str, ...]
) -> None:
    caplog.set_level(logging.DEBUG, logger="moneybin")
    source = write(folder)

    imported = _wire(await import_files([str(source)], refresh=False))
    previewed = _wire(await import_preview(str(source)))

    # A CSV preview shows its own rows by design, so only its explanation is held.
    shown = _explained(previewed)
    explained = {k: shown[k] for k in ("diagnosis", "choices")}
    seen = json.dumps([imported, explained, previewed["actions"]])
    if source.suffix != ".csv" and source.suffix != ".xlsx":
        seen += json.dumps(previewed)
    for canary in canaries:
        assert canary not in seen
        assert canary not in caplog.text


@pytest.mark.parametrize(
    ("write", "target", "reason"),
    [
        pytest.param(
            _GOOD_CSV,
            "moneybin.extractors.tabular.readers.read_file",
            "file_unreadable",
            id="csv-read",
        ),
        pytest.param(
            write_debit_credit_statement_pdf,
            "moneybin.extractors.pdf.extractor.PDFExtractor.extract",
            "file_unreadable",
            id="pdf-read",
        ),
        pytest.param(
            write_debit_credit_statement_pdf,
            "moneybin.extractors.pdf.routing.route_pdf_import",
            "unrecognized",
            id="pdf-route",
        ),
    ],
)
@pytest.mark.parametrize("error", [ValueError, RuntimeError])
async def test_an_error_quoting_the_file_is_not_repeated(
    folder: Path,
    monkeypatch: MonkeyPatch,
    caplog: LogCaptureFixture,
    write: Writer,
    target: str,
    reason: str,
    error: type[Exception],
) -> None:
    def _quote_a_cell(*_: Any, **__: Any) -> None:
        raise error("could not convert 'CANARYFINCH'")

    caplog.set_level(logging.DEBUG, logger="moneybin")
    source = write(folder)
    monkeypatch.setattr(target, _quote_a_cell)

    imported = _wire(await import_files([str(source)], refresh=False))
    previewed = _wire(await import_preview(str(source)))

    [row] = imported["data"]["files"]
    assert row["diagnosis"]["reason"] == reason
    assert _explained(previewed)["diagnosis"] == row["diagnosis"]
    assert "CANARYFINCH" not in json.dumps([imported, previewed]) + caplog.text
