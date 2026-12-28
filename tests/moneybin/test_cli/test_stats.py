"""`moneybin stats` rendering — requirements 23-25 of cli-output-coherence.md.

The database is stubbed: these tests are about what the command prints for a
given set of `app.metrics` rows, not about how the rows get there.
"""

from __future__ import annotations

import json
from collections.abc import Generator, Sequence
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock

import pytest
import typer
from typer.testing import CliRunner

from moneybin.cli import pager
from moneybin.cli.commands.stats import stats_command
from moneybin.cli.terminal import TerminalPolicy, TerminalSymbols

runner = CliRunner()

_RECORDED = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def _app() -> typer.Typer:
    """Wrap the command alone, so a test never builds the whole CLI."""
    app = typer.Typer()
    app.command(name="stats")(stats_command)
    return app


def _paging_policy() -> TerminalPolicy:
    return TerminalPolicy(
        output="text",
        interactive=True,
        page=True,
        color=False,
        style=False,
        animate_progress=False,
        stage_chatter=False,
        ascii=True,
        width=40,
        height=2,
        symbols=TerminalSymbols("OK", "!", "X", ">"),
        minus="-",
    )


def _policy_factory(**_kwargs: object) -> TerminalPolicy:
    return _paging_policy()


def _capture_page(pages: list[str]):
    def capture(text: str, *, color: bool, wide: bool) -> bool:
        pages.append(text)
        return True

    return capture


def _patch_rows(
    monkeypatch: pytest.MonkeyPatch, rows: Sequence[tuple[Any, ...]]
) -> None:
    """Stub the database so `stats` reads exactly ``rows``."""
    db = MagicMock()
    db.execute.return_value.fetchall.return_value = list(rows)

    @contextmanager
    def fake_get_database(*_a: Any, **_kw: Any) -> Generator[MagicMock, None, None]:
        yield db

    monkeypatch.setattr("moneybin.cli.commands.stats.get_database", fake_get_database)


def test_stats_pages_all_metric_domains_as_one_answer_and_no_pager_matches(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A long stats read pages its full grouped answer while JSON remains separate."""
    _patch_rows(
        monkeypatch,
        [
            ("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED),
            ("moneybin_export_runs", "counter", "{}", 7.0, 1, _RECORDED),
        ],
    )
    monkeypatch.setattr(
        "moneybin.cli.commands.stats.get_terminal_policy", _policy_factory
    )
    pages: list[str] = []
    monkeypatch.setattr(pager, "page_text", _capture_page(pages))

    paged = runner.invoke(_app(), [])
    direct = runner.invoke(_app(), ["--no-pager"])

    assert paged.exit_code == 0, paged.output
    assert direct.exit_code == 0, direct.output
    assert len(pages) == 1
    assert "Import pipeline" in pages[0]
    assert "Export delivery" in pages[0]
    assert (
        pages[0].replace("\n\nq return to shell\n", "").rstrip()
        == direct.stdout.rstrip()
    )


@pytest.mark.parametrize("quiet", [False, True])
def test_empty_stats_keeps_scope_and_action_when_quiet(
    monkeypatch: pytest.MonkeyPatch, quiet: bool
) -> None:
    """Quiet cannot erase a requested empty stats result or its next action."""
    _patch_rows(monkeypatch, [])

    result = runner.invoke(_app(), [*(["--quiet"] if quiet else [])])

    assert result.exit_code == 0, result.output
    assert "Metrics" in result.stdout
    assert "No metrics recorded yet." in result.stdout
    assert "Run an import, refresh, or report" in result.stdout


def test_stats_json_remains_unpaged_operation_metadata(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The text pager does not wrap or reshape stats' declared JSON exemption."""
    _patch_rows(
        monkeypatch,
        [("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED)],
    )

    result = runner.invoke(_app(), ["--output", "json"])

    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["metrics"][0]["name"] == "moneybin_import_records"
    assert "Metrics" not in result.stdout


def test_two_label_sets_of_one_metric_render_as_distinguishable_lines(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Requirement 23: no two rendered lines share a label.

    `app.metrics` partitions on (metric_name, metric_type, labels), so one
    metric with two label sets is two rows. Rendering the name alone prints
    the same words twice with different numbers beside them, which reads as a
    display bug rather than as two dimensions of one measurement.
    """
    _patch_rows(
        monkeypatch,
        [
            (
                "moneybin_import_duration_seconds",
                "histogram",
                '{"source_type": "plaid"}',
                4.0,
                3,
                _RECORDED,
            ),
            (
                "moneybin_import_duration_seconds",
                "histogram",
                '{"source_type": "csv"}',
                9.0,
                3,
                _RECORDED,
            ),
        ],
    )

    result = runner.invoke(_app(), [])

    assert result.exit_code == 0, result.output
    assert "plaid" in result.output, result.output
    assert "csv" in result.output, result.output
    # Requirement 16: the dimension reaches the reader as prose, not as the
    # `key=value` fragment requirement 1 calls a table spelled badly. The label
    # name is renderer copy and gets spelled out; only the value is data.
    assert "source_type=" not in result.output, result.output
    assert "source type: plaid" in result.output, result.output


def test_a_duration_histogram_still_renders_seconds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Requirement 24's other half — declaring a unit must not lose `s`."""
    _patch_rows(
        monkeypatch,
        [
            (
                "moneybin_import_duration_seconds",
                "histogram",
                "{}",
                1.5,
                1,
                _RECORDED,
            )
        ],
    )

    result = runner.invoke(_app(), [])

    assert result.exit_code == 0, result.output
    assert "1.50 s over 1 session" in result.output, result.output


def test_metrics_are_grouped_under_a_domain_header(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Requirement 25: group by domain with a header per group.

    One alphabetical list interleaves unrelated subsystems, so a reader
    scanning for import health reads past export and MCP rows to find it.
    """
    _patch_rows(
        monkeypatch,
        [
            ("moneybin_export_runs", "counter", "{}", 7.0, 1, _RECORDED),
            ("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED),
        ],
    )

    result = runner.invoke(_app(), [])

    assert result.exit_code == 0, result.output
    # A header is a line of its own. Substring-matching "Export" would pass on
    # the ungrouped list too, because the metric line already starts with the
    # word — the assertion has to be that the word appears *alone*.
    headers = [line.strip() for line in result.output.splitlines()]
    assert "Export delivery" in headers, result.output
    assert "Import pipeline" in headers, result.output
    # The registry declares import before export, and the blocks follow it —
    # alphabetical order by name would have reversed them.
    assert headers.index("Import pipeline") < headers.index("Export delivery")


def test_a_domain_header_and_its_metric_lines_agree_on_casing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An acronym is spelled once, so the two places it renders cannot drift.

    The header comes from the domain and the line from the metric name. Cased
    separately, `MCP` heads a block whose only row says `Mcp` — the same word
    twice, two ways, on adjacent lines.
    """
    _patch_rows(
        monkeypatch,
        [
            (
                "moneybin_mcp_tool_duration_seconds",
                "histogram",
                "{}",
                1.9,
                3,
                _RECORDED,
            )
        ],
    )

    result = runner.invoke(_app(), [])

    assert result.exit_code == 0, result.output
    assert "Mcp" not in result.output, result.output
    assert result.output.count("MCP") == 2, result.output


def _registered_metrics() -> set[str]:
    """Every MoneyBin metric name as ``app.metrics`` stores it.

    ``metric.name`` is the name `flush_to_duckdb` writes, with no `_total` suffix.
    """
    from prometheus_client import REGISTRY

    return {
        metric.name
        for metric in REGISTRY.collect()
        if metric.name.startswith("moneybin_")
    }


def test_the_domains_name_exactly_the_registered_metrics() -> None:
    """`stats` hides a stored name with no domain, so a missing entry hides a counter."""
    from moneybin.metrics.registry import METRIC_DOMAINS

    assert set(METRIC_DOMAINS) == _registered_metrics()


def _store_metrics(
    monkeypatch: pytest.MonkeyPatch, rows: Sequence[tuple[str, str, float, int]]
) -> None:
    """Store ``(name, type, value, hour)`` rows in a real `app.metrics` table."""
    import duckdb

    conn = duckdb.connect()  # the query is under test, not the encrypted database
    conn.execute("CREATE SCHEMA app")
    conn.execute(
        "CREATE TABLE app.metrics (metric_name VARCHAR, metric_type VARCHAR, "
        "labels JSON, value DOUBLE, recorded_at TIMESTAMPTZ)"
    )
    conn.executemany(
        "INSERT INTO app.metrics VALUES (?, ?, '{}', ?, ?)",
        [
            [name, kind, value, _RECORDED + timedelta(hours=hour)]
            for name, kind, value, hour in rows
        ],
    )

    @contextmanager
    def fake_get_database(*_a: Any, **_kw: Any) -> Generator[Any, None, None]:
        yield conn

    monkeypatch.setattr("moneybin.cli.commands.stats.get_database", fake_get_database)


def _stored_values(*args: str) -> dict[str, tuple[float, int]]:
    result = runner.invoke(_app(), ["--output", "json", *args])
    assert result.exit_code == 0, result.output
    return {
        row["name"]: (row["value"], row["snapshots"])
        for row in json.loads(result.stdout)["metrics"]
    }


def test_sessions_add_up_and_a_gauge_keeps_its_latest_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Each process saves its own counts once, so a total spans every session."""
    _store_metrics(
        monkeypatch,
        [
            ("moneybin_import_records", "counter", 40.0, 0),
            ("moneybin_import_records", "counter", 2.0, 1),
            ("moneybin_import_duration_seconds", "histogram", 1.5, 0),
            ("moneybin_import_duration_seconds", "histogram", 0.5, 1),
            ("moneybin_categorization_auto_rate", "gauge", 0.9, 1),
            ("moneybin_categorization_auto_rate", "gauge", 0.2, 0),
        ],
    )

    assert _stored_values() == {
        "moneybin_import_records": (42.0, 2),
        "moneybin_import_duration_seconds": (2.0, 2),
        "moneybin_categorization_auto_rate": (0.9, 2),
    }


def test_a_removed_counter_left_in_the_table_is_not_shown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _store_metrics(
        monkeypatch,
        [
            ("moneybin_since_removed", "counter", 3.0, 0),
            ("moneybin_import_records", "counter", 1.0, 0),
        ],
    )

    assert _stored_values() == {"moneybin_import_records": (1.0, 1)}
    assert _stored_values("--metric", "since") == {}


def test_populated_stats_header_counts_metrics_across_domains(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The header names the scope and how many metrics landed in how many domains."""
    _patch_rows(
        monkeypatch,
        [
            ("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED),
            ("moneybin_export_runs", "counter", "{}", 7.0, 1, _RECORDED),
        ],
    )

    result = runner.invoke(_app(), ["--no-pager"])

    assert result.exit_code == 0, result.output
    assert "All recorded metrics" in result.stdout
    assert "2 across 2 domains" in result.stdout
    assert result.stdout.count("Metrics") == 1


def test_populated_stats_header_uses_the_singular_for_one_domain(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _patch_rows(
        monkeypatch,
        [("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED)],
    )

    result = runner.invoke(_app(), ["--no-pager"])

    assert result.exit_code == 0, result.output
    assert "1 across 1 domain" in result.stdout
    assert "1 domains" not in result.stdout


def test_populated_stats_header_names_the_requested_scope(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`--since` and `--metric` narrow the scope line, not only the query."""
    _patch_rows(
        monkeypatch,
        [("moneybin_import_records", "counter", "{}", 40.0, 1, _RECORDED)],
    )

    result = runner.invoke(
        _app(), ["--no-pager", "--since", "7d", "--metric", "import"]
    )

    assert result.exit_code == 0, result.output
    assert "Recorded metrics — metric family 'import', last 7d" in result.stdout
    assert "All recorded metrics" not in result.stdout
