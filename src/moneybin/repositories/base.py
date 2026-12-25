"""``BaseRepo`` — shared contract for audited writes to protected ``app.*`` tables.

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of a
protected ``app.*`` table flows through a ``*Repo`` subclass. ``BaseRepo`` owns the
three pieces of mechanics every repository shares, so the contract is structural
rather than per-method discipline:

- ``_transaction`` — open/commit/rollback a DuckDB transaction, or join a
  caller's transaction (``in_outer_txn=True``). DuckDB has no nested
  transactions, so cascading writes within one user action must share one.
- ``_emit_audit`` — the **single** audit-emission point. It pairs the mutation
  with an ``app.audit_log`` row (via ``AuditService``) and is the only place
  ``app_mutation_audit_emitted_total`` increments, so the metric counts every
  repository mutation exactly once (Req 11).
- ``_serialize_for_audit`` — JSON-friendly view of a row for ``before_value`` /
  ``after_value``. Captures the **full** row (Req 4), not a diff.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Callable, Generator, Iterable, Mapping, Sequence
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from typing import Any, ClassVar, cast

import duckdb
from prometheus_client import Gauge
from sqlglot import exp

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import RecoveryAction, UserError
from moneybin.metrics.registry import app_mutation_audit_emitted_total
from moneybin.services._validators import validate_category_text
from moneybin.services.audit_service import AuditEvent, AuditService
from moneybin.tables import TableRef
from moneybin.temporal import format_utc
from moneybin.temporal_contract import decode_audit_row, read_audit_temporal_policy

logger = logging.getLogger(__name__)


def quote_ident(name: str) -> str:
    """Double-quote a SQL identifier (security.md defense-in-depth for interpolation).

    Repository column/PK names are code-supplied constants, but per
    `.claude/rules/security.md` identifiers interpolated into SQL must be quoted
    regardless — never bare f-string interpolation, even after validation.
    """
    return exp.to_identifier(name, quoted=True).sql("duckdb")


#: A row's primary key: one value, or a tuple in ``pk_columns`` order.
type RowKey = str | tuple[object, ...]


class BaseRepo:
    """Base class for repositories that own protected ``app.*`` mutation SQL.

    Subclasses set :attr:`repository` (the metric label) and implement
    table-specific mutation methods that:

    1. open (or join) a transaction via :meth:`_transaction`,
    2. read the full pre-mutation row,
    3. write through :meth:`_audited_write` or :meth:`_audited_delete`, which
       pair the statement with its audit row,

    returning the :class:`AuditEvent` so callers can thread its ``audit_id`` as
    ``parent_audit_id`` on subsequent mutations in the same user action.

    Methods that change several rows per statement, or whose audit image is not
    one row of ``table_ref``, write by hand and call :meth:`_emit_audit`.
    """

    #: Stable repository label for the ``app_mutation_audit_emitted_total`` metric.
    repository: ClassVar[str]

    #: The protected ``app.*`` table this repo owns. Drives undo targeting and
    #: the dispatch registry (REC-PR3).
    table_ref: ClassVar[TableRef]

    #: Primary-key column(s) of ``table_ref`` — a tuple so composite keys (e.g.
    #: ``transaction_tags`` = ``(transaction_id, tag)``) work uniformly. The undo
    #: engine builds its WHERE clause from these.
    pk_columns: ClassVar[tuple[str, ...]]

    #: Every column of ``table_ref``, in the order an audit image lists them.
    #: Read by :meth:`_read_row`, so by every repo that uses
    #: :meth:`_audited_write` or :meth:`_audited_delete`.
    columns: ClassVar[tuple[str, ...]]

    #: Members of ``columns`` stored as JSON text, decoded for the audit image.
    json_columns: ClassVar[frozenset[str]] = frozenset()

    #: Column(s) whose values, joined by :attr:`target_id_separator`, are the
    #: audit ``target_id`` of a row. Defaults to ``pk_columns``. Undo rows and the
    #: doctor's audit-coverage check both build the id from these, so they MUST
    #: name what the forward mutations pass as ``target_id``.
    target_id_columns: ClassVar[tuple[str, ...]]
    target_id_separator: ClassVar[str] = "|"

    #: Timestamp column(s) the repo's writes advance; the latest one is when the
    #: row last changed. The doctor looks for an audit row at or after it.
    watermark_columns: ClassVar[tuple[str, ...]] = ("updated_at",)

    #: Abstract repository bases opt out of concrete-table metadata validation.
    abstract: ClassVar[bool] = False

    #: Columns of ``table_ref`` a restore must re-validate with
    #: ``validate_category_text`` before writing them back verbatim (issue
    #: #547). Empty by default. Every repo owning a category/subcategory-shaped
    #: text column declares the applicable column names here — found by
    #: sweeping every ``BaseRepo`` table's schema for such a column, not by
    #: trusting a fixed list (a fixed count in this comment is exactly the kind
    #: of claim that goes stale the next time a table is added, so none is
    #: given): ``user_categories``, ``user_merchants``, ``transaction_splits``,
    #: ``budgets``, ``categorization_rules``, ``proposed_rules``,
    #: ``transaction_categories``, ``rule_conflicts``, and
    #: ``categorization_decisions``. The admissibility rule itself is stated in
    #: exactly one place, ``services._validators.validate_category_text`` —
    #: this only says which of THIS table's columns that rule applies to. See
    #: :meth:`_require_admissible`.
    _CATEGORY_TEXT_COLUMNS: ClassVar[tuple[str, ...]] = ()

    #: Old column name to new, for columns a migration renamed. Audit images
    #: keep the names they were captured with, so undo translates them.
    renamed_columns: ClassVar[Mapping[str, str]] = {}

    #: Columns a migration dropped, which undo leaves out of an older image.
    dropped_columns: ClassVar[frozenset[str]] = frozenset()

    #: The one grandfathered non-``app`` table a ``BaseRepo`` subclass owns
    #: (MB-255). ``ManualInvestmentTransactionsRepo`` predates this guard and
    #: owns ``raw.manual_investment_transactions`` — a deliberate exception,
    #: not a gap: MB-255 moved ``import_log`` (the only other ``raw`` table a
    #: repo owned) to ``app``, so this is now the sole survivor. Naming it
    #: here rather than leaving the class docstring's "owns protected
    #: `app.*` tables" wording unchecked is exactly the fix MB-255 made —
    #: an unchecked docstring contract is how MB-248's false prerequisite got
    #: written. A second exception is a decision to take deliberately, not
    #: one to add quietly by extending this set.
    _NON_APP_TABLE_EXCEPTIONS: ClassVar[frozenset[str]] = frozenset({
        "ManualInvestmentTransactionsRepo"
    })

    def __init_subclass__(cls, **kwargs: object) -> None:
        """Fail at class-definition time if a repo omits required metadata.

        Each repo must declare ``repository`` (metric label), ``table_ref`` (the
        owned table), and ``pk_columns`` (its primary key). Without this, a
        missing attr only surfaces as an ``AttributeError`` deep in a runtime
        path — fail fast at import instead.

        Also enforces that ``table_ref`` names an ``app.*`` table, per the
        named exception above — the concrete guard behind this class's
        "protected `app.*` mutation" contract.
        """
        super().__init_subclass__(**kwargs)
        if cls.__dict__.get("abstract", False):
            return
        for attr, why in (
            ("repository", "the app_mutation_audit_emitted_total metric label"),
            ("table_ref", "the owned app.* table (undo targeting + dispatch)"),
            ("pk_columns", "the table's primary-key columns (undo WHERE clause)"),
        ):
            if not hasattr(cls, attr):
                raise TypeError(
                    f"{cls.__name__} must set a class-level `{attr}` — {why}."
                )
        if not hasattr(cls, "target_id_columns"):
            cls.target_id_columns = cls.pk_columns
        table_ref = cls.table_ref
        if (
            table_ref.schema != "app"
            and cls.__name__ not in BaseRepo._NON_APP_TABLE_EXCEPTIONS
        ):
            raise TypeError(
                f"{cls.__name__}.table_ref names {table_ref.full_name!r}, not an "
                "app.* table. BaseRepo owns protected app.* mutation (Invariant "
                "10); add it to BaseRepo._NON_APP_TABLE_EXCEPTIONS only as a "
                "deliberate, documented decision."
            )

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Bind to an open Database; lazily build an ``AuditService`` if absent."""
        self._db = db
        self._audit = audit if audit is not None else AuditService(db)

    @property
    def _audit_target(self) -> tuple[str, str]:
        """The (schema, table) audit-target prefix, derived from ``table_ref``.

        Repos pass ``(*self._audit_target, entity_id)`` as the audit target;
        deriving it here keeps the table named in exactly one place per repo.
        """
        return (self.table_ref.schema, self.table_ref.name)

    @contextmanager
    def _transaction(self, *, in_outer_txn: bool = False) -> Generator[None]:
        """Run the block in a transaction, or as a no-op inside a caller's txn.

        ``in_outer_txn=True`` lets a service (or another repo) that already opened
        a transaction compose this mutation into it. On top of
        :meth:`Database.transaction` this publishes investment dependency
        changes, which a service opening its own transaction does not do.
        """
        from moneybin.investments.dependency_publication import dependency_publication

        with (
            self._db.transaction(join=in_outer_txn),
            dependency_publication(self._db),
        ):
            yield

    def _audited_write(
        self,
        sql: str,
        params: list[Any],
        *,
        key: RowKey,
        before: dict[str, Any] | None,
        action: str,
        actor: str,
        parent_audit_id: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Run one single-row ``INSERT``/``UPDATE`` and record its audit row.

        Call inside :meth:`_transaction`. ``before`` has no default so that each
        caller says what was there: :meth:`_require_row` for a row that must
        exist, :meth:`_read_row` for an upsert, ``None`` for a new row. ``key``
        locates the row *after* the write.
        """
        self._db.execute(sql, params)
        after = self._require_row(key)
        return self._emit_audit(
            action=action,
            target=(*self._audit_target, self._row_target_id(after)),
            before=self._serialize_for_audit(before),
            after=self._serialize_for_audit(after),
            actor=actor,
            parent_audit_id=parent_audit_id,
            context=context,
        )

    def _audited_delete(
        self,
        before: dict[str, Any],
        *,
        action: str,
        actor: str,
        parent_audit_id: str | None = None,
        context: dict[str, Any] | None = None,
    ) -> AuditEvent:
        """Delete the row ``before`` describes and record its audit row.

        Call inside :meth:`_transaction`, with the full row just read there.
        """
        where, params = self._pk_where(before)
        self._db.execute(
            f"DELETE FROM {self.table_ref.full_name} WHERE {where}",  # noqa: S608  # TableRef + sqlglot-quoted pk; values parameterized
            params,
        )
        return self._emit_audit(
            action=action,
            target=(*self._audit_target, self._row_target_id(before)),
            before=self._serialize_for_audit(before),
            after=None,
            actor=actor,
            parent_audit_id=parent_audit_id,
            context=context,
        )

    def _decode_row(self, row: tuple[Any, ...]) -> dict[str, Any]:
        """Map a fetched ``columns`` row to values, decoding ``json_columns``."""
        out: dict[str, Any] = {}
        for column, value in zip(self.columns, row, strict=True):
            out[column] = (
                json.loads(value)
                if column in self.json_columns and isinstance(value, str)
                else value
            )
        return out

    def _read_row(self, key: RowKey) -> dict[str, Any] | None:
        """Read one full row by primary key, or ``None``."""
        cols = ", ".join(quote_ident(c) for c in self.columns)
        where, params = self._pk_where(self._key_values(key))
        row = self._db.execute(
            f"SELECT {cols} FROM {self.table_ref.full_name} WHERE {where}",  # noqa: S608  # TableRef + sqlglot-quoted identifiers; values parameterized
            params,
        ).fetchone()
        return None if row is None else self._decode_row(row)

    def _require_row(self, key: RowKey) -> dict[str, Any]:
        """Read one full row by primary key, or raise ``ValueError``.

        So a mutation on a missing key raises instead of recording a change that
        never happened.
        """
        row = self._read_row(key)
        if row is None:
            described = ", ".join(
                f"{col}={value!r}" for col, value in self._key_values(key).items()
            )
            raise ValueError(f"{described} not found")
        return row

    def _key_values(self, key: RowKey) -> dict[str, Any]:
        """Pair a primary key with ``pk_columns``."""
        values = key if isinstance(key, tuple) else (key,)
        return dict(zip(self.pk_columns, values, strict=True))

    def _emit_audit(
        self,
        *,
        action: str,
        target: tuple[str | None, str | None, str | None],
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
        actor: str,
        parent_audit_id: str | None = None,
        context: dict[str, Any] | None = None,
        is_undo: bool = False,
        undoes_operation_id: str | None = None,
    ) -> AuditEvent:
        """Emit one paired ``app.audit_log`` row and bump the repo mutation metric.

        The single audit-emission point for every repository. A repo that mutates
        without routing through here shows up as a gap between
        ``app_mutation_audit_emitted_total`` and ``audit_events_emitted_total`` —
        the contract-violation signal Invariant 10 exists to catch.

        Both counters increment here, inside the caller's transaction and before
        its commit (matching the pre-existing ``audit_events_emitted_total``
        behavior). A subsequent commit failure therefore over-counts both by one
        relative to durable rows — an accepted trade-off: the two counters stay in
        lockstep (so the contract-violation gap *between* them is unaffected), and
        a rollback after a successful audit insert is rare. Prometheus counters are
        best-effort telemetry, not a durable ledger.

        ``is_undo`` / ``undoes_operation_id`` mark rows written by :meth:`undo_event`
        so the undo is itself queryable and undoable (REC-PR3).
        """
        event = self._audit.record_audit_event(
            action=action,
            target=target,
            before=before,
            after=after,
            actor=actor,
            parent_audit_id=parent_audit_id,
            context=context,
            is_undo=is_undo,
            undoes_operation_id=undoes_operation_id,
        )
        from moneybin.investments.dependency_publication import record_dependency_change

        record_dependency_change(self._db, event)
        app_mutation_audit_emitted_total.labels(
            repository=self.repository, action=action
        ).inc()
        return event

    def _emit_audits(
        self,
        *,
        action: str,
        changes: list[
            tuple[
                tuple[str | None, str | None, str | None],
                dict[str, Any] | None,
                dict[str, Any] | None,
            ]
        ],
        actor: str,
        parent_audit_id: str | None = None,
    ) -> list[AuditEvent]:
        """Emit row-grain audits for a batch mutation with one database write."""
        events = self._audit.record_audit_events(
            action=action,
            changes=changes,
            actor=actor,
            parent_audit_id=parent_audit_id,
        )
        if events:
            app_mutation_audit_emitted_total.labels(
                repository=self.repository, action=action
            ).inc(len(events))
        return events

    def _fetch_one(
        self,
        table_ref: TableRef,
        columns: Sequence[str],
        pk_col: str,
        pk_value: object,
        *,
        decode: Callable[[tuple[Any, ...]], dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None:
        """Read one row by primary key as a ``column → value`` dict, or ``None``.

        The shared full-row read every repo uses to capture ``before``/``after``
        state. ``decode`` lets a repo with encoded columns (e.g. JSON) post-process
        the raw tuple; the default zips ``columns`` to the row. ``pk_col`` is a
        code-supplied column name, never user input.
        """
        cols = ", ".join(quote_ident(c) for c in columns)
        safe_pk = quote_ident(pk_col)
        row = self._db.execute(
            f"SELECT {cols} FROM {table_ref.full_name} WHERE {safe_pk} = ?",  # noqa: S608  # TableRef + sqlglot-quoted identifiers
            [pk_value],
        ).fetchone()
        if row is None:
            return None
        if decode is not None:
            return decode(row)
        return dict(zip(columns, row, strict=True))

    @staticmethod
    def _require(
        row: dict[str, Any] | None, pk_col: str, pk_value: object
    ) -> dict[str, Any]:
        """Return ``row``, or raise ``ValueError`` when the keyed row is absent.

        The shared "read the before-image, fail if it's already gone" guard every
        UPDATE/DELETE uses before mutating — so a mutation on a missing key raises
        instead of emitting a phantom ``before=None``/``after=None`` audit row.
        """
        if row is None:
            raise ValueError(f"{pk_col}={pk_value!r} not found")
        return row

    @staticmethod
    def _serialize_for_audit(
        row: Mapping[str, Any] | None,
    ) -> dict[str, Any] | None:
        """Return a JSON-serializable copy of a full row for before/after capture.

        ``AuditService`` calls ``json.dumps`` on the payload, which rejects
        ``datetime``/``date`` and ``Decimal``. Convert temporals to ISO-8601 and
        ``Decimal`` to ``str`` (lossless — Phase 2 undo restores exact values);
        pass everything else through unchanged. ``None`` maps to ``None`` so
        ``before_value`` for an INSERT (no prior row) stays null.
        """
        if row is None:
            return None
        out: dict[str, Any] = {}
        for key, value in row.items():
            if isinstance(value, Decimal):
                out[key] = str(value)
            elif isinstance(value, datetime):
                out[key] = format_utc(value)
            elif isinstance(value, date):
                out[key] = value.isoformat()
            else:
                out[key] = value
        return out

    def refresh_pending_gauge(self) -> None:
        """Re-read any review-queue gauge this table feeds. No-op by default.

        Undo reverses through repos rather than the services that own a queue, so
        the refreshers those services run on every accept and reject do not fire
        on the way back. A repo whose table backs a pending gauge overrides this;
        ``UndoService`` calls it once per touched repo after the undo commits.
        Declaring it here rather than mapping tables to refreshers in the undo
        consumer keeps the knowledge in the repo that owns the table, the way
        ``undo_dispatch`` already resolves repos by their own metadata.
        """

    def undo_event(
        self,
        event: AuditEvent,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> AuditEvent | None:
        """Synthesize and apply the inverse of one audited mutation.

        The inverse is derived purely from the event's full-row before/after
        capture (Req 4), so one generic implementation reverses every repo:

        - INSERT (``before`` is None) → DELETE the row it created.
        - DELETE (``after`` is None) → re-INSERT the row it removed.
        - UPDATE (both present) → restore every column to its before-image,
          locating the row by the *after* image's primary key so a pk-changing
          update (e.g. a tag rename) is found by its current key.

        A no-op event (decoded ``before == after``, including both-None)
        writes nothing and returns ``None``. Otherwise the undo is itself
        audited (``is_undo=True``, ``undoes_operation_id=event.operation_id``) and
        the new event is returned — so it is undoable in turn (undo-the-undo).

        Temporal fields are decoded on copies before validation or mutation.
        Legacy naive instants require accepted migration provenance. DuckDB
        auto-casts ISO business dates to ``DATE`` and decimal strings to
        ``DECIMAL``, and binds ``dict``/``list`` directly to ``JSON``/array
        columns — so no per-repo type handling is needed (``match_signals`` JSON
        and ``exemplars`` arrays round-trip natively).

        A DELETE-undo or UPDATE-undo that would write ``before`` back verbatim
        first runs it through :meth:`_require_admissible` — the write path can
        reject a value (e.g. blank category text, #517) that an older audit row
        still carries, and restoring it here would resurrect state no live
        write path can produce (#547). No-op on the many repos with no declared
        ``_CATEGORY_TEXT_COLUMNS``.
        """
        if event.before_value is None and event.after_value is None:
            return None
        try:
            policy = read_audit_temporal_policy(self._db)
            before = (
                decode_audit_row(event, event.before_value, policy, image_side="before")
                if event.before_value is not None
                else None
            )
            after = (
                decode_audit_row(event, event.after_value, policy, image_side="after")
                if event.after_value is not None
                else None
            )
            before, after = self._current_columns(before), self._current_columns(after)
        except ValueError:
            raise UserError(
                "Cannot undo: historical timestamps lack unambiguous accepted "
                "UTC upgrade provenance. Inspect the operation and its upgrade evidence.",
                code=error_codes.RECOVERY_NO_PATH,
            ) from None

        if before == after:
            return None
        with self._transaction(in_outer_txn=in_outer_txn):
            resulting = before
            if before is None and after is not None:
                self._require_capture(after, self.pk_columns, event)
                # None unless a repo keeps the row (see AccountSettingsRepo).
                resulting = self._delete_by_pk(after)
            elif after is None and before is not None:
                self._require_capture(before, self._not_null_columns(), event)
                self._require_admissible(before, event)
                self._insert_row(before)
            elif before is not None and after is not None:
                self._require_capture(after, self.pk_columns, event)
                # before must be as complete as after, or the restore silently
                # writes only the captured columns and leaves the rest at their
                # current (post-mutation) values.
                self._require_capture(before, after.keys(), event)
                self._require_admissible(before, event)
                self._restore_row(before=before, locate=after)
            # Target the row the inverse actually leaves behind, not event.target_id:
            # a PK-changing undo (tag rename restore) lands on the *before* key, so
            # reusing the post-mutation key would mis-scope cascade blocking. One of
            # before/after is always set here — the both-None case returned early.
            result_row = cast("dict[str, Any]", before if before is not None else after)
            return self._emit_audit(
                action=f"{event.action}.undo",
                target=(
                    event.target_schema,
                    event.target_table,
                    self._row_target_id(result_row),
                ),
                before=self._serialize_for_audit(after),
                after=self._serialize_for_audit(resulting),
                actor=actor,
                is_undo=True,
                undoes_operation_id=event.operation_id,
            )

    def _current_columns(self, image: dict[str, Any] | None) -> dict[str, Any] | None:
        """An audit image in today's columns, not those it was captured with."""
        if image is None:
            return None
        return {
            self.renamed_columns.get(key, key): value
            for key, value in image.items()
            if key not in self.dropped_columns
        }

    def _not_null_columns(self) -> set[str]:
        """Column names of ``table_ref`` that reject NULL, from the live catalog.

        Used to reject undo of a legacy partial-capture row *before* it reaches a
        raw DuckDB NOT NULL error — see :meth:`_require_capture`.
        """
        rows = self._db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? AND is_nullable = 'NO'",
            [self.table_ref.schema, self.table_ref.name],
        ).fetchall()
        return {r[0] for r in rows}

    def _require_capture(
        self, image: dict[str, Any], required: Iterable[str], event: AuditEvent
    ) -> None:
        """Refuse to reverse an audit row whose capture is missing ``required`` keys.

        Pre-PR rows (e.g. a ``note.delete`` that stored only ``note_id``/``text``)
        predate the full-row capture Invariant 10 Req 4 now guarantees. Reversing
        them would re-INSERT a row missing NOT NULL columns or locate by an absent
        primary key — surfacing as a raw DuckDB / ``KeyError`` crash. Fail cleanly
        with a recovery code the surface can render instead.
        """
        missing = set(required) - set(image)
        if missing:
            raise UserError(
                f"Cannot undo {event.action!r}: its audit row predates full-row "
                f"capture and is missing {sorted(missing)} on {event.target_table} "
                "— not reversible.",
                code=error_codes.RECOVERY_NO_PATH,
            )

    def _require_admissible(self, row: dict[str, Any], event: AuditEvent) -> None:
        """Refuse to write ``row`` back verbatim if the write path would now reject it.

        Design decision (issue #547): refuse with a classified error rather than
        rebuild the affected tables with a DB-level ``CHECK`` — DuckDB has no
        ``ALTER TABLE ADD CONSTRAINT``, so a `CHECK` needs a create/copy/drop/rename
        per table (the cost #517 already declined to pay); refusing is a code-only
        change that reuses the write path's own validator, so the rule stays
        stated in exactly one place (``validate_category_text``) instead of a
        second copy restated in SQL. This makes the specific audited operation
        permanently un-undoable through this path — accepted because the
        alternative is silently resurrecting a value no live write path can
        produce (the #547 scenario: a pre-#517 blank category survives a
        migration cleanup by hiding inside a delete's audit row). The error names
        the exact field and offending value so the row is not a dead end: the
        other captured fields stay visible via ``system_audit(view="detail")``
        and the entity can be recreated with a valid value through the table's
        normal write tool. That inspection step is a real, structured
        ``recovery_actions`` entry, not just prose — an empty list paired with
        a code other than ``RECOVERY_NO_PATH`` is the exact anti-pattern
        data-recovery-contract.md's Resolved Design Decision 6 rules out (a
        caller reading an empty list has no way to distinguish "nothing can be
        done" from "the actionable step just isn't wired up").

        Checks only ``_CATEGORY_TEXT_COLUMNS`` — empty by default, so this is a
        no-op for every table that doesn't declare it.
        """
        for column in self._CATEGORY_TEXT_COLUMNS:
            value = row.get(column)
            if value is None:
                continue
            try:
                validate_category_text(value, column)
            except ValueError as exc:
                raise UserError(
                    f"Cannot undo {event.action!r}: the captured {column}="
                    f"{value!r} on {event.target_table} is no longer admissible "
                    f"({exc}). Undo cannot restore a value the write path would "
                    "refuse — create a corrected row through the normal write "
                    "path instead.",
                    code=error_codes.UNDO_VALUE_INADMISSIBLE,
                    recovery_actions=[
                        RecoveryAction(
                            tool="system_audit",
                            arguments={
                                "view": "detail",
                                "operation_id": event.operation_id,
                            },
                            rationale=(
                                "Inspect this operation's other captured "
                                "fields, then recreate the entity with a "
                                "valid value through its normal write tool."
                            ),
                            confidence="certain",
                            idempotent=True,
                        )
                    ],
                ) from exc

    def _row_target_id(self, row: dict[str, Any]) -> str:
        """The audit ``target_id`` for ``row`` — the row's own identity (row-grain).

        This MUST mirror the value the repo's forward mutations pass as
        ``target_id`` so undo rows and forward rows scope to the same row (e.g.
        tag rename undo must land on the pre-rename key, not the post-rename
        one). Otherwise ``UndoService``'s "block, don't cascade" guard finds no
        later change and restores a stale value over a newer one. A ``date`` from
        the live row and an ISO string from an audit payload give the same id.
        """
        return self.target_id_separator.join(
            str(row[column]) for column in self.target_id_columns
        )

    def _pk_where(self, row: dict[str, Any]) -> tuple[str, list[Any]]:
        """Build a ``col = ? AND …`` clause + params from ``pk_columns``."""
        clauses = [f"{quote_ident(col)} = ?" for col in self.pk_columns]
        return " AND ".join(clauses), [row[col] for col in self.pk_columns]

    def _delete_by_pk(self, row: dict[str, Any]) -> dict[str, Any] | None:
        """Delete the row whose primary key matches ``row`` (undo of an INSERT).

        Returns the audit image of the row left behind; ``None`` when it is gone.
        """
        where, params = self._pk_where(row)
        self._db.execute(
            f"DELETE FROM {self.table_ref.full_name} WHERE {where}",  # noqa: S608  # TableRef + sqlglot-quoted pk; values parameterized
            params,
        )
        return None

    def _insert_row(self, row: dict[str, Any]) -> None:
        """Re-insert a full captured row (undo of a DELETE)."""
        cols = list(row.keys())
        col_sql = ", ".join(quote_ident(c) for c in cols)
        placeholders = ", ".join("?" for _ in cols)
        self._db.execute(
            f"INSERT INTO {self.table_ref.full_name} ({col_sql}) "  # noqa: S608  # TableRef + sqlglot-quoted columns; values parameterized
            f"VALUES ({placeholders})",
            [row[c] for c in cols],
        )

    def _restore_row(self, *, before: dict[str, Any], locate: dict[str, Any]) -> None:
        """Restore every column to its before-image (undo of an UPDATE).

        ``locate`` is the after-image, so the WHERE clause keys on the row's
        *current* primary key — correct even when the update changed the key.
        """
        set_cols = list(before.keys())
        set_sql = ", ".join(f"{quote_ident(c)} = ?" for c in set_cols)
        where, where_params = self._pk_where(locate)
        self._db.execute(
            f"UPDATE {self.table_ref.full_name} SET {set_sql} WHERE {where}",  # noqa: S608  # TableRef + sqlglot-quoted columns; values parameterized
            [before[c] for c in set_cols] + where_params,
        )


class LinkDecisionsRepoBase(BaseRepo):
    """Shared audited mechanics for link-decision review queues.

    Concrete queues provide their table shape, action prefix, review ordering,
    review unit, and pending gauge. Domain-specific decision input and
    transition validation remain on the concrete repositories.
    """

    abstract: ClassVar[bool] = True
    action_prefix: ClassVar[str]
    pending_order_by: ClassVar[tuple[str, ...]]
    #: Columns naming what one review item is about; its candidates may be tied.
    review_unit: ClassVar[tuple[str, ...]]
    pending_gauge: ClassVar[Gauge]

    def __init_subclass__(cls, **kwargs: object) -> None:
        """Treat concrete decision queues as concrete while keeping this base abstract."""
        cls.abstract = False
        super().__init_subclass__(**kwargs)

    def refresh_pending_gauge(self) -> None:
        """Set this queue's gauge to :meth:`count_pending`; log a failure, never raise.

        Callers refresh after their decision commits, so raising would report a
        saved decision as an error, and skip any work the caller still has to do.
        """
        try:
            self.pending_gauge.set(self.count_pending())
        except Exception as exc:  # telemetry must not fail a committed decision
            # Type, not message: a DuckDB error can carry the database path.
            logger.warning(
                f"Could not refresh the {self.table_ref.name} pending gauge: "
                f"{type(exc).__name__}"
            )

    def _columns_sql(self) -> str:
        """Quoted projection for this queue's full-row reads."""
        return ", ".join(quote_ident(column) for column in self.columns)

    def _fetch_row(self, decision_id: str) -> dict[str, Any] | None:
        """Read one decoded decision row by its stable queue key."""
        return self._fetch_one(
            self.table_ref,
            self.columns,
            "decision_id",
            decision_id,
            decode=self._decode_row,
        )

    def fetch_by_id(self, decision_id: str) -> dict[str, Any] | None:
        """Read one decision row, treating an uninitialized queue as empty."""
        try:
            return self._fetch_row(decision_id)
        except duckdb.CatalogException:
            return None

    def _insert_decision(
        self,
        *,
        values: Mapping[str, Any],
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Insert one decision and its paired audit row from concrete queue values."""
        decision_id = str(values["decision_id"])
        columns = tuple(values) + ("decided_at",)
        column_sql = ", ".join(quote_ident(column) for column in columns)
        placeholders = ", ".join("?" for _ in values)
        encoded_values = [
            json.dumps(value)
            if column in self.json_columns and value is not None
            else value
            for column, value in values.items()
        ]
        with self._transaction(in_outer_txn=in_outer_txn):
            self._db.execute(
                f"INSERT INTO {self.table_ref.full_name} ({column_sql}) "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
                f"VALUES ({placeholders}, CURRENT_TIMESTAMP)",
                encoded_values,
            )
            after = self._fetch_row(decision_id)
            return self._emit_audit(
                action=f"{self.action_prefix}.insert",
                target=(*self._audit_target, decision_id),
                before=None,
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def _update_status(
        self,
        decision_id: str,
        *,
        status: str,
        decided_by: str,
        actor: str,
        extra_values: Mapping[str, Any] | None = None,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Stamp a queue decision's status and optional queue-specific fields."""
        assignments = {
            "status": status,
            "decided_by": decided_by,
            **(extra_values or {}),
        }
        set_sql = ", ".join(f"{quote_ident(column)} = ?" for column in assignments)
        with self._transaction(in_outer_txn=in_outer_txn):
            resolved_before = self._require(
                self._fetch_row(decision_id), "decision_id", decision_id
            )
            self._validate_status_transition(decision_id, resolved_before, status)
            self._db.execute(
                f"UPDATE {self.table_ref.full_name} SET {set_sql}, "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
                "decided_at = CURRENT_TIMESTAMP WHERE decision_id = ?",
                [*assignments.values(), decision_id],
            )
            after = self._fetch_row(decision_id)
            return self._emit_audit(
                action=f"{self.action_prefix}.update_status",
                target=(*self._audit_target, decision_id),
                before=self._serialize_for_audit(resolved_before),
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def _validate_status_transition(
        self, decision_id: str, before: dict[str, Any], status: str
    ) -> None:
        """Apply a queue-specific transition guard inside the write transaction."""

    def reverse(
        self,
        decision_id: str,
        *,
        reversed_by: str,
        actor: str,
        parent_audit_id: str | None = None,
        in_outer_txn: bool = False,
    ) -> AuditEvent:
        """Reverse an accepted or rejected decision with a paired audit row."""
        with self._transaction(in_outer_txn=in_outer_txn):
            before = self._require(
                self._fetch_row(decision_id), "decision_id", decision_id
            )
            if before["status"] not in ("accepted", "rejected"):
                raise ValueError(
                    f"{self.table_ref.name}.reverse: cannot reverse decision "
                    f"{decision_id} with status {before['status']!r}; only "
                    "accepted/rejected decisions can be reversed"
                )
            self._db.execute(
                f"UPDATE {self.table_ref.full_name} "  # noqa: S608  # TableRef + parameterized values
                "SET reversed_at = CURRENT_TIMESTAMP, reversed_by = ?, "
                "status = 'reversed' WHERE decision_id = ?",
                [reversed_by, decision_id],
            )
            after = self._fetch_row(decision_id)
            return self._emit_audit(
                action=f"{self.action_prefix}.reverse",
                target=(*self._audit_target, decision_id),
                before=self._serialize_for_audit(before),
                after=self._serialize_for_audit(after),
                actor=actor,
                parent_audit_id=parent_audit_id,
            )

    def _list_with_status(
        self, *, status: str, order_by: tuple[str, ...]
    ) -> list[dict[str, Any]]:
        """Read non-reversed decisions with one declared status and ordering."""
        order_sql = ", ".join(quote_ident(column) for column in order_by)
        try:
            rows = self._db.execute(
                f"SELECT {self._columns_sql()} FROM {self.table_ref.full_name} "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
                "WHERE status = ? AND reversed_at IS NULL "
                f"ORDER BY {order_sql}",
                [status],
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return [self._decode_row(row) for row in rows]

    def list_pending(self) -> list[dict[str, Any]]:
        """Read active review items in this queue's declared grouping order."""
        return self._list_with_status(status="pending", order_by=self.pending_order_by)

    def list_pending_groups(
        self,
        *,
        item_id_columns: tuple[str, ...],
        limit: int | None = None,
        decision_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Read complete selected groups before decoding or display enrichment."""
        if limit is not None and limit <= 0:
            return []
        if not set(item_id_columns) <= set(self.columns):
            raise ValueError("Review grouping must use declared repository columns")
        group_columns = self.review_unit
        group_sql = ", ".join(quote_ident(column) for column in group_columns)
        order_sql = ", ".join(quote_ident(column) for column in self.pending_order_by)
        # A legacy group's displayed source is its first decision's source.
        item_parts = ", ".join(
            quote_ident(column)
            if column in group_columns
            else f"FIRST({quote_ident(column)} ORDER BY {order_sql})"
            for column in item_id_columns
        )
        params: list[Any] = []
        if decision_id is not None:
            selection = (
                "WHERE decision_id = ? AND status = 'pending' AND reversed_at IS NULL"
            )
            params.append(decision_id)
        else:
            selection = (
                "WHERE status = 'pending' AND reversed_at IS NULL "
                f"GROUP BY {group_sql} ORDER BY CONCAT_WS(':', {item_parts}), {group_sql}"
            )
            if limit is not None:
                selection += " LIMIT ?"
                params.append(limit)
        same_group = " AND ".join(
            f"selected.{quote_ident(column)} = queue.{quote_ident(column)}"
            for column in group_columns
        )
        try:
            rows = self._db.execute(
                f"""
                WITH selected AS (
                    SELECT {group_sql} FROM {self.table_ref.full_name} {selection}
                )
                SELECT {self._columns_sql()} FROM {self.table_ref.full_name} AS queue
                WHERE status = 'pending' AND reversed_at IS NULL
                  AND EXISTS (SELECT 1 FROM selected WHERE {same_group})
                ORDER BY {order_sql}
                """,  # noqa: S608  # TableRef and validated quoted columns only; values bound
                params,
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return [self._decode_row(row) for row in rows]

    def count_pending(self) -> int:
        """Return how many items await review, treating a missing table as empty.

        Tied candidates for one ``review_unit`` are one item, as in
        :meth:`list_pending_groups`.
        """
        unit_sql = ", ".join(quote_ident(column) for column in self.review_unit)
        try:
            row = self._db.execute(
                f"SELECT COUNT(*) FROM (SELECT DISTINCT {unit_sql} "  # noqa: S608  # TableRef + code-supplied quoted columns
                f"FROM {self.table_ref.full_name} "
                "WHERE status = 'pending' AND reversed_at IS NULL)"
            ).fetchone()
        except duckdb.CatalogException:
            return 0
        return int(row[0]) if row else 0

    def history(self, *, limit: int | None = 50) -> list[dict[str, Any]]:
        """Read decisions newest-first, with a deterministic tie-breaker."""
        if limit is not None:
            limit = max(limit, 0)
        limit_clause = "LIMIT ?" if limit is not None else ""
        params = [limit] if limit is not None else []
        try:
            rows = self._db.execute(
                f"SELECT {self._columns_sql()} FROM {self.table_ref.full_name} "  # noqa: S608  # TableRef + code-supplied quoted columns; values parameterized
                f"ORDER BY decided_at DESC NULLS LAST, decision_id DESC {limit_clause}",
                params,
            ).fetchall()
        except duckdb.CatalogException:
            return []
        return [self._decode_row(row) for row in rows]
