"""Tests for refresh-pipeline integration in the import flow."""

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from moneybin.services.refresh_outcome import StageOutcome


class TestImportRefreshIntegration:
    """Tests that the refresh pipeline is hooked into the import flow."""

    @patch("moneybin.services.import_service._refresh")
    @patch("moneybin.services.import_service.ImportService._import_ofx")
    @patch("moneybin.services.import_service._detect_file_type", return_value="ofx")
    def test_refresh_runs_after_load(
        self,
        mock_detect: MagicMock,
        mock_import_ofx: MagicMock,
        mock_refresh: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Verify refresh() is called once after a successful import."""
        from moneybin.orchestration.refresh import RefreshResult
        from moneybin.services.import_service import ImportResult, ImportService

        qfx = tmp_path / "test.qfx"
        qfx.touch()
        mock_import_ofx.return_value = ImportResult(
            file_path=str(qfx), file_type="ofx", transactions=3, row_count=3, accounts=1
        )
        mock_refresh.return_value = RefreshResult(applied=True, duration_seconds=0.0)

        db = MagicMock()
        db.path = tmp_path / "test.duckdb"
        ImportService(db).import_file(qfx, refresh=True)

        mock_refresh.assert_called_once_with(db)

    @patch("moneybin.services.import_service._refresh")
    @patch("moneybin.services.import_service.ImportService._import_ofx")
    @patch("moneybin.services.import_service._detect_file_type", return_value="ofx")
    def test_refresh_false_skips_pipeline(
        self,
        mock_detect: MagicMock,
        mock_import_ofx: MagicMock,
        mock_refresh: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Verify the refresh pipeline is skipped when refresh=False."""
        from moneybin.services.import_service import ImportResult, ImportService

        qfx = tmp_path / "test.qfx"
        qfx.touch()
        mock_import_ofx.return_value = ImportResult(
            file_path=str(qfx), file_type="ofx", transactions=3, row_count=3, accounts=1
        )

        db = MagicMock()
        db.path = tmp_path / "test.duckdb"
        ImportService(db).import_file(qfx, refresh=False)

        mock_refresh.assert_not_called()

    @patch("moneybin.services.import_service._refresh")
    @patch("moneybin.services.import_service.ImportService._import_ofx")
    @patch("moneybin.services.import_service._detect_file_type", return_value="ofx")
    def test_refresh_failure_raises(
        self,
        mock_detect: MagicMock,
        mock_import_ofx: MagicMock,
        mock_refresh: MagicMock,
        tmp_path: Path,
    ) -> None:
        """Single-file import path is fail-loud: SQLMesh error propagates."""
        import pytest

        from moneybin.orchestration.refresh import RefreshResult
        from moneybin.services.import_service import ImportResult, ImportService

        qfx = tmp_path / "test.qfx"
        qfx.touch()
        mock_import_ofx.return_value = ImportResult(
            file_path=str(qfx), file_type="ofx", transactions=3, row_count=3, accounts=1
        )
        mock_refresh.return_value = RefreshResult(
            applied=False, duration_seconds=None, error="plan failed"
        )

        db = MagicMock()
        db.path = tmp_path / "test.duckdb"
        with pytest.raises(RuntimeError, match="SQLMesh transforms failed") as caught:
            ImportService(db).import_file(qfx, refresh=True)
        from moneybin.services.import_service import ImportRefreshError

        assert isinstance(caught.value, ImportRefreshError)
        assert caught.value.result is mock_import_ofx.return_value
        assert caught.value.result is not None
        assert caught.value.result.row_count == 3

    @patch("moneybin.services.import_service._refresh")
    @patch("moneybin.services.import_service.ImportService._import_ofx")
    @patch("moneybin.services.import_service._detect_file_type", return_value="ofx")
    def test_single_file_import_records_transfers_its_refresh_retired(
        self,
        mock_detect: MagicMock,
        mock_import_ofx: MagicMock,
        mock_refresh: MagicMock,
        tmp_path: Path,
    ) -> None:
        """A single-file import reports transfers its own refresh reversed.

        ``import_file`` calls ``_refresh`` with no ``steps``, so it runs the
        full cascade including ``match`` — and the match step reconciles, which
        can reverse a transfer the user had accepted. This is the default
        ``moneybin import files <one-file>`` invocation, so dropping the count
        here hides the reversal on the most common path there is.
        """
        from moneybin.orchestration.refresh import RefreshResult
        from moneybin.services.import_service import ImportResult, ImportService

        qfx = tmp_path / "test.qfx"
        qfx.touch()
        mock_import_ofx.return_value = ImportResult(
            file_path=str(qfx), file_type="ofx", transactions=3, row_count=3, accounts=1
        )
        mock_refresh.return_value = RefreshResult(
            applied=True, duration_seconds=0.05, transfers_retired=2
        )

        db = MagicMock()
        db.path = tmp_path / "test.duckdb"
        result = ImportService(db).import_file(qfx, refresh=True)

        assert result.transfers_retired == 2


class TestRefreshCategorizationProposalSummary:
    """Tests that pending auto-rule proposals appear in the refresh log output."""

    @patch("moneybin.services.auto_rule_service.AutoRuleService")
    @patch("moneybin.services.categorization.CategorizationService")
    @patch("moneybin.services.transform_service.TransformService._apply_sqlmesh")
    @patch("moneybin.matching.engine.TransactionMatcher")
    @patch("moneybin.matching.priority.seed_source_priority")
    def test_logs_proposal_count_when_pending(
        self,
        mock_seed: MagicMock,
        mock_matcher_cls: MagicMock,
        mock_apply: MagicMock,
        mock_cat_cls: MagicMock,
        mock_auto_cls: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """Pending proposals trigger a hint line referencing auto-review."""
        import logging

        from moneybin.orchestration.refresh import refresh
        from moneybin.services.transform_service import ApplyResult

        mock_apply.return_value = ApplyResult(applied=True, duration_seconds=0.0)
        cat = mock_cat_cls.return_value
        cat.orchestrator.categorize_pending.return_value = {
            "total": 5,
            "merchant": 3,
            "rule": 2,
            "plaid": 0,
            "source_category_map": 0,
        }
        from moneybin.privacy.payloads.categorize import AutoStatsPayload

        mock_auto_cls.return_value.stats.return_value = AutoStatsPayload(
            active_auto_rules=0, pending_proposals=4, transactions_categorized=0
        )

        with (
            patch(
                "moneybin.services.transform_service.TransformService.prepare_investments",
                return_value=StageOutcome(step="investment_match", ran=True),
            ),
            caplog.at_level(logging.INFO, logger="moneybin.orchestration.refresh"),
        ):
            refresh(MagicMock())

        text = "\n".join(r.message for r in caplog.records)
        assert "4 new auto-rule proposals" in text
        assert "review list --type auto-rules" in text
        mock_auto_cls.return_value.stats.assert_called_once()

    @patch("moneybin.services.auto_rule_service.AutoRuleService")
    @patch("moneybin.services.categorization.CategorizationService")
    @patch("moneybin.services.transform_service.TransformService._apply_sqlmesh")
    @patch("moneybin.matching.engine.TransactionMatcher")
    @patch("moneybin.matching.priority.seed_source_priority")
    def test_no_proposal_line_when_zero(
        self,
        mock_seed: MagicMock,
        mock_matcher_cls: MagicMock,
        mock_apply: MagicMock,
        mock_cat_cls: MagicMock,
        mock_auto_cls: MagicMock,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        """No pending proposals → no hint line."""
        import logging

        from moneybin.orchestration.refresh import refresh
        from moneybin.services.transform_service import ApplyResult

        mock_apply.return_value = ApplyResult(applied=True, duration_seconds=0.0)
        cat = mock_cat_cls.return_value
        cat.orchestrator.categorize_pending.return_value = {
            "total": 1,
            "merchant": 1,
            "rule": 0,
            "plaid": 0,
            "source_category_map": 0,
        }
        from moneybin.privacy.payloads.categorize import AutoStatsPayload

        mock_auto_cls.return_value.stats.return_value = AutoStatsPayload(
            active_auto_rules=0, pending_proposals=0, transactions_categorized=0
        )

        with (
            patch(
                "moneybin.services.transform_service.TransformService.prepare_investments",
                return_value=StageOutcome(step="investment_match", ran=True),
            ),
            caplog.at_level(logging.INFO, logger="moneybin.orchestration.refresh"),
        ):
            refresh(MagicMock())

        text = "\n".join(r.message for r in caplog.records)
        assert "auto-rule proposals" not in text
        assert "review list" not in text
        mock_auto_cls.return_value.stats.assert_called_once()
