"""Tests for ``ImportLogRepo`` — batch-lifecycle bookkeeping over app.import_log."""

import json
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database
from moneybin.repositories.import_log_repo import ImportLogRepo
from moneybin.services.import_service import ImportService


def test_get_import_history_preserves_legacy_started_at_only_query() -> None:
    """The live import-status helper keeps its frozen ordering behavior."""
    db = MagicMock(spec=Database)
    db.execute.return_value.fetchall.return_value = []

    ImportLogRepo(db).get_import_history(limit=7)

    query, params = db.execute.call_args.args
    assert "ORDER BY started_at DESC\n                LIMIT ?" in query
    assert "import_id DESC" not in query
    assert "OFFSET" not in query
    assert params == [7]


class TestBeginImport:
    """begin_import creates a 'importing' status row and returns a UUID."""

    def test_returns_uuid_string(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/test.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking", "savings"],
        )
        assert len(import_id) == 36
        assert import_id.count("-") == 4

    def test_writes_pending_row(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/test.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        row = db.execute(
            "SELECT source_file, source_type, source_origin, status, account_names "
            "FROM app.import_log WHERE import_id = ?",
            [import_id],
        ).fetchone()
        assert row is not None
        assert row[0] == "/tmp/test.ofx"  # noqa: S108  # test fixture path in assertion
        assert row[1] == "ofx"
        assert row[2] == "wells_fargo"
        assert row[3] == "importing"
        assert json.loads(row[4]) == ["checking"]


class TestFinalizeImport:
    """finalize_import updates status, counts, and completed_at."""

    def test_marks_complete(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/test.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=100,
            rows_imported=100,
            outcome="imported",
        )
        row = db.execute(
            "SELECT status, rows_imported, completed_at "
            "FROM app.import_log WHERE import_id = ?",
            [import_id],
        ).fetchone()
        assert row is not None
        assert row[0] == "complete"
        assert row[1] == 100
        assert row[2] is not None

    def test_persists_rejection_details_as_json(self, db: Database) -> None:
        """Per-row rejection reasons round-trip through the JSON column.

        ``moneybin import history`` and ``import_status`` read this column to
        explain why rows were rejected, so a broken encode ships silently.
        """
        details = [
            {"row": "7", "reason": "unparseable date"},
            {"row": "12", "reason": "missing amount"},
        ]
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/rejects.csv",  # noqa: S108  # test fixture path
            source_type="csv",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="partial",
            rows_total=20,
            rows_imported=18,
            outcome="imported",
            rows_rejected=2,
            rejection_details=details,
        )
        row = db.execute(
            "SELECT rejection_details FROM app.import_log WHERE import_id = ?",
            [import_id],
        ).fetchone()
        assert row is not None
        assert json.loads(row[0]) == details

    def test_omitted_rejection_details_stays_null(self, db: Database) -> None:
        """The empty case writes NULL, not the string ``"null"`` or ``"[]"``.

        Pairs with the round-trip above so a swapped ternary on the
        ``json.dumps(...) if rejection_details else None`` branch fails one
        test or the other rather than passing both.
        """
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/clean.csv",  # noqa: S108  # test fixture path
            source_type="csv",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=20,
            rows_imported=20,
            outcome="imported",
            rejection_details=[],
        )
        row = db.execute(
            "SELECT rejection_details FROM app.import_log WHERE import_id = ?",
            [import_id],
        ).fetchone()
        assert row is not None
        assert row[0] is None


class TestFindExistingImport:
    """find_existing_import detects prior imports of the same source_file."""

    def test_returns_none_for_new_file(self, db: Database) -> None:
        result = ImportLogRepo(db).find_existing_import("/tmp/never_imported.ofx")  # noqa: S108  # test fixture path
        assert result is None

    def test_returns_import_id_and_status_for_imported_file(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/once.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import("/tmp/once.ofx")  # noqa: S108  # test fixture path
        assert result == (import_id, "complete")

    def test_returns_importing_status_for_in_progress_batch(self, db: Database) -> None:
        """A crashed/in-progress batch is detectable so callers can craft a clear error."""
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/in_progress.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        # Don't finalize — simulate a crash mid-import.
        result = ImportLogRepo(db).find_existing_import("/tmp/in_progress.ofx")  # noqa: S108  # test fixture path
        assert result == (import_id, "importing")

    def test_skips_reverted_imports(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/reverted.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=0,
            rows_imported=0,
            outcome="imported",
        )
        # Revert lives on the service, not the repo; use it as setup so the
        # real assertion (find_existing_import skips reverted batches) stays
        # focused on this repo's behavior.
        ImportService(db).revert_confirmed(import_id, verify=lambda _live: None)
        result = ImportLogRepo(db).find_existing_import("/tmp/reverted.ofx")  # noqa: S108  # test fixture path
        assert result is None


class TestFindExistingImportByContent:
    """A moved, renamed, or re-downloaded copy is still the same document.

    Path-only matching misses the ordinary cases: the browser saving a second
    download as ``statement (1).pdf``, or the user filing the statement out of
    Downloads before importing. Both land as a fresh batch, and the import then
    re-asks which account the statement belongs to — a second decision point on
    a document already answered, where a different answer re-keys every row.
    """

    _DIGEST = "a" * 64
    _OTHER_DIGEST = "b" * 64

    def test_matches_a_renamed_copy_by_content(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.pdf",  # noqa: S108  # test fixture path
            source_type="pdf",
            source_origin="chase",
            account_names=["sapphire"],
            file_sha256=self._DIGEST,
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Statements/2026-06 chase.pdf",  # noqa: S108  # test fixture path
            file_sha256=self._DIGEST,
        )
        assert result == (import_id, "complete")

    def test_a_changed_file_at_the_same_path_is_a_new_import(
        self, db: Database
    ) -> None:
        """Same name, different bytes — July's statement saved over June's.

        Reusing one filename is ordinary: a fixed download-manager target, or
        just overwriting last month's file. The path predicate exists for rows
        that predate ``file_sha256`` and therefore carry NULL; once a row has a
        real digest, content is what identifies it, and different bytes are a
        different document. Matching such a row on path alone would reject a
        genuinely new statement as "already imported".
        """
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
            file_sha256=self._DIGEST,
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/statement.ofx",  # noqa: S108  # same path...
            file_sha256=self._OTHER_DIGEST,  # ...different bytes
        )
        assert result is None

    def test_does_not_match_different_content_at_a_new_path(self, db: Database) -> None:
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/june.pdf",  # noqa: S108  # test fixture path
            source_type="pdf",
            source_origin="chase",
            account_names=["sapphire"],
            file_sha256=self._DIGEST,
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/july.pdf",  # noqa: S108  # test fixture path
            file_sha256=self._OTHER_DIGEST,
        )
        assert result is None

    def test_a_real_digest_never_matches_a_row_imported_before_the_column(
        self, db: Database
    ) -> None:
        """Batches predating file_sha256 carry NULL — not a wildcard."""
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/legacy.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/legacy-copy.ofx",  # noqa: S108  # test fixture path
            file_sha256=self._DIGEST,
        )
        assert result is None

    def test_an_unknown_digest_does_not_collapse_two_legacy_rows(
        self, db: Database
    ) -> None:
        """NULL == NULL must not match: a caller with no digest matches on path only."""
        import_id = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/legacy.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            import_id,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/unrelated.ofx",  # noqa: S108  # test fixture path
            file_sha256=None,
        )
        assert result is None

    def test_a_legacy_path_blocks_until_that_path_has_a_digest(
        self, db: Database
    ) -> None:
        """The first re-import at a legacy path is still refused.

        A row predating ``file_sha256`` carries no content to compare against,
        so whether this is the same document is genuinely unknowable. Refusing
        and letting ``--force`` decide is the conservative answer, and this
        pins it: only the *permanence* below is the defect.
        """
        legacy = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            legacy,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            file_sha256=self._DIGEST,
        )
        assert result == (legacy, "complete")

    def test_a_legacy_row_stops_answering_once_its_path_has_a_digest(
        self, db: Database
    ) -> None:
        """A legacy row must not veto every future import at its path.

        Nothing backfills that NULL — a ``--force`` re-import writes a new
        digest-backed row *beside* the legacy one rather than retiring it. So
        while the path fallback stays live, the legacy row keeps answering for
        its path forever, and every later statement saved to a reused download
        target is rejected as already imported. Once the same path has been
        imported with a real digest, content is available for that path and the
        legacy row's "something was imported here" is subsumed by it.
        """
        legacy = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            legacy,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        digest_backed = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
            file_sha256=self._DIGEST,
        )
        ImportLogRepo(db).finalize_import(
            digest_backed,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )

        # Next month's statement, saved over the same filename: neither row
        # describes these bytes.
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            file_sha256=self._OTHER_DIGEST,
        )
        assert result is None

    def test_a_digest_backed_path_still_recognizes_its_own_content(
        self, db: Database
    ) -> None:
        """Retiring the legacy fallback must not cost real duplicate detection."""
        legacy = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
        )
        ImportLogRepo(db).finalize_import(
            legacy,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        digest_backed = ImportLogRepo(db).begin_import(
            source_file="/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            source_type="ofx",
            source_origin="wells_fargo",
            account_names=["checking"],
            file_sha256=self._DIGEST,
        )
        ImportLogRepo(db).finalize_import(
            digest_backed,
            status="complete",
            rows_total=1,
            rows_imported=1,
            outcome="imported",
        )
        result = ImportLogRepo(db).find_existing_import(
            "/tmp/Downloads/statement.ofx",  # noqa: S108  # test fixture path
            file_sha256=self._DIGEST,
        )
        assert result == (digest_backed, "complete")


class TestBeginImportValidatesSourceType:
    """begin_import raises ValueError for unrecognized source_type values."""

    def test_rejects_unknown_source_type(self, db: Database) -> None:
        with pytest.raises(ValueError, match="Unknown source_type"):
            ImportLogRepo(db).begin_import(
                source_file="/tmp/x",  # noqa: S108  # test fixture path
                source_type="nope",  # type: ignore[arg-type]  # intentional: testing runtime validation
                source_origin="x",
                account_names=[],
            )


class TestImportOutcome:
    """The outcome column carries one of the five recovery outcomes."""

    @staticmethod
    def _begin(db: Database) -> str:
        return ImportLogRepo(db).begin_import(
            source_file="/tmp/outcome.csv",  # noqa: S108  # test fixture path
            source_type="csv",
            source_origin="bank",
            account_names=["checking"],
        )

    @pytest.mark.parametrize(
        ("status", "outcome"),
        [
            ("complete", "imported"),
            ("complete", "kept_as_tables"),
            ("failed", "needs_help"),
            ("failed", "needs_decision"),
            ("failed", "unsupported"),
        ],
    )
    def test_finalize_persists_each_outcome(
        self, db: Database, status: str, outcome: str
    ) -> None:
        import_id = self._begin(db)
        ImportLogRepo(db).finalize_import(
            import_id,
            status=status,  # type: ignore[arg-type]  # parametrized literal
            rows_total=3,
            rows_imported=3,
            outcome=outcome,  # type: ignore[arg-type]  # parametrized literal
        )
        row = db.execute(
            "SELECT outcome FROM app.import_log WHERE import_id = ?", [import_id]
        ).fetchone()
        assert row == (outcome,)

    def test_finalize_rejects_unknown_outcome(self, db: Database) -> None:
        import_id = self._begin(db)
        with pytest.raises(ValueError, match="Invalid import outcome"):
            ImportLogRepo(db).finalize_import(
                import_id,
                status="complete",
                rows_total=1,
                rows_imported=1,
                outcome="nope",  # type: ignore[arg-type]  # intentional: testing runtime validation
            )
        row = db.execute(
            "SELECT status, outcome FROM app.import_log WHERE import_id = ?",
            [import_id],
        ).fetchone()
        assert row == ("importing", None)

    def test_close_import_persists_and_validates_outcome(self, db: Database) -> None:
        repo = ImportLogRepo(db)
        import_id = self._begin(db)
        with pytest.raises(ValueError, match="Invalid import outcome"):
            repo.close_import(
                import_id,
                status="complete",
                rows_imported=1,
                outcome="nope",  # type: ignore[arg-type]  # intentional: testing runtime validation
            )
        repo.close_import(
            import_id, status="complete", rows_imported=1, outcome="imported"
        )
        row = db.execute(
            "SELECT outcome FROM app.import_log WHERE import_id = ?", [import_id]
        ).fetchone()
        assert row == ("imported",)


def test_utc_import_cursor_keeps_offset_ties_in_non_utc_session(db: Database) -> None:
    """Typed instant predicates keep equal-time ids across a non-UTC session."""
    db.execute("SET TimeZone = 'America/New_York'")
    repo = ImportLogRepo(db)
    for row_id, stamp in [
        ("a", "2026-10-01T09:00:00-04:00"),
        ("b", "2026-10-01T13:00:00Z"),
    ]:
        import_id = repo.begin_import(
            source_file="synthetic.csv",
            source_type="csv",
            source_origin="synthetic",
            account_names=[],
        )
        db.execute(
            "UPDATE app.import_log SET import_id = ?, started_at = CAST(? AS TIMESTAMPTZ) WHERE import_id = ?",
            [row_id, stamp, import_id],
        )
    first = repo.get_import_history_page(limit=1)
    assert first.snapshot_started_at == "2026-10-01T13:00:00.000000Z"
    assert [row["import_id"] for row in first.records] == ["b"]
    second = repo.get_import_history_page(
        limit=1,
        snapshot_started_at=first.snapshot_started_at,
        snapshot_import_id=first.snapshot_import_id,
        after_started_at="2026-10-01T13:00:00Z",
        after_import_id="b",
        snapshot_total=first.total_count,
    )
    assert [row["import_id"] for row in second.records] == ["a"]
    assert second.total_count == 2
    assert second.has_more is False
