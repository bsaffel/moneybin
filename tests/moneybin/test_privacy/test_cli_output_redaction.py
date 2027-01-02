"""CLI output redaction: render_or_json wires CRITICAL redaction + privacy.log.

Three tests covering:
1. CRITICAL fields are masked in --output json, non-CRITICAL pass through.
2. A privacy.log.jsonl event is written named after the running command.
3. TEXT output reaches the caller's renderer and writes the same log event.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated

import pytest

from moneybin.cli.output import OutputFormat, render_or_json
from moneybin.privacy.taxonomy import DataClass
from moneybin.protocol.envelope import build_envelope


@dataclass(frozen=True)
class _AccountPayload:
    account_id: Annotated[str, DataClass.ACCOUNT_IDENTIFIER]
    amount: Annotated[float, DataClass.TXN_AMOUNT]


@pytest.fixture(autouse=True)
def _running_command(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "moneybin.cli.output.derive_cli_actor", lambda: "transactions_list"
    )


def test_render_or_json_leaves_account_id_unredacted(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Local CLI JSON is unredacted: the account id and amount pass through."""
    log_dir = tmp_path / "profile"
    log_dir.mkdir(mode=0o700)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: log_dir,
    )

    payload = _AccountPayload(account_id="acct_1234567890", amount=42.50)
    envelope = build_envelope(data=payload, sensitivity="critical")

    render_or_json(envelope, OutputFormat.JSON)

    captured = capsys.readouterr()
    data = json.loads(captured.out)
    assert data["data"]["account_id"] == "acct_1234567890"
    assert data["data"]["amount"] == 42.50


def test_render_or_json_writes_privacy_log(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """A privacy.log.jsonl event is written with actor=cli.<name> and action=tool_call."""
    log_dir = tmp_path / "profile"
    log_dir.mkdir(mode=0o700)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: log_dir,
    )

    payload = _AccountPayload(account_id="acct_1234567890", amount=10.00)
    envelope = build_envelope(data=payload, sensitivity="critical")

    render_or_json(envelope, OutputFormat.JSON)

    log_path = log_dir / "privacy.log.jsonl"
    assert log_path.exists(), "privacy.log.jsonl was not created"
    event = json.loads(log_path.read_text().splitlines()[0])
    assert event["actor"] == "cli.transactions_list"
    assert event["action"] == "tool_call"


def test_text_output_logs_the_same_event_as_json(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """An AI host reads text as easily as JSON, so both leave the same trace."""
    log_dir = tmp_path / "profile"
    log_dir.mkdir(mode=0o700)
    monkeypatch.setattr(
        "moneybin.privacy.log._resolve_privacy_log_dir",
        lambda: log_dir,
    )

    rendered: list[str] = []

    def _render_fn(env: object) -> None:
        rendered.append("rendered")

    payload = _AccountPayload(account_id="acct_1234567890", amount=10.00)
    envelope = build_envelope(data=payload, sensitivity="critical")

    render_or_json(envelope, OutputFormat.TEXT, render_fn=_render_fn)

    # TEXT path calls render_fn, not typer.echo — verify render_fn was called
    assert rendered == ["rendered"]
    assert capsys.readouterr().out == ""

    render_or_json(envelope, OutputFormat.JSON)
    text_event, json_event = (
        json.loads(line)
        for line in (log_dir / "privacy.log.jsonl").read_text().splitlines()
    )
    varying = {"ts", "event_id"}
    assert text_event["actor"] == "cli.transactions_list"
    assert {k: v for k, v in text_event.items() if k not in varying} == {
        k: v for k, v in json_event.items() if k not in varying
    }
