"""The lifecycle capability behind ``moneybin reports create / set / delete``.

R5 of ``docs/specs/reports-dynamic.md``: one service owns save, update, rename,
archive, and delete, and both surfaces reach the same outcomes through it.
Reading a saved report is *not* here — that is the shipped ``reports``
catalog/runner, which spans all three tiers.

Every mutation goes through :class:`UserReportsRepo` per Invariant 10; this
service composes the repo and never issues DML of its own.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.limits import (
    DESCRIPTION_MAX_LEN,
    IDENTIFIER_MAX_LEN,
    REPORT_PARAMS_MAX_LEN,
    REPORT_QUERY_MAX_LEN,
)
from moneybin.metrics import registry as metrics
from moneybin.reports._framework.catalog import get_report_catalog
from moneybin.reports._framework.contract import USER_REPORT_NAME, ParamSpec
from moneybin.reports._framework.derive import check_saved_query
from moneybin.reports._framework.dynamic import (
    declared_params,
    stored_params,
    unknown_semantics,
)
from moneybin.repositories.user_reports_repo import UNSET, Unset, UserReportsRepo
from moneybin.services.audit_service import AuditEvent
from moneybin.services.entity_reference import (
    EntityCandidate,
    ResolvedEntity,
    resolve_entity_reference,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class SaveOutcome:
    """One completed save.

    ``hidden_columns`` names each ``schema.table.column`` the query reads as a
    stand-in, because a filter on one never matches a real number and says so
    only by returning no rows.
    """

    report_id: str
    name: str
    hidden_columns: tuple[str, ...] = ()


def _require_bounded(value: str | None, *, field: str, limit: int) -> None:
    """Bound one stored text field, because ``VARCHAR`` does not.

    ``security.md`` requires a maximum on user-supplied strings before they reach
    the database. Every field here is reachable from one ``reports create`` —
    ``--sql-file`` reads a file of any size — and an unbounded blob is then
    re-rendered by ``reports list``, ``reports explain``, and every export
    receipt. The length is reported; the value never is.
    """
    if value is not None and len(value) > limit:
        raise UserError(
            f"A report's {field} may not exceed {limit} characters.",
            code=error_codes.REPORT_FIELD_TOO_LONG,
            details={"field": field, "limit": limit, "length": len(value)},
        )


def _require_bounded_params(entries: Sequence[Mapping[str, Any]]) -> None:
    """Bound the stored ``params`` JSON — the one field a declaration can inflate.

    Measured on the serialized block rather than on any single declared string,
    because that JSON is what the row stores, what the catalog republishes on
    every listing, and what each later mutation copies into its before/after audit
    images. One check therefore covers a long default, a long help string, and a
    large number of parameters at once.
    """
    _require_bounded(json.dumps(entries), field="params", limit=REPORT_PARAMS_MAX_LEN)


class UserReportsService:
    """Save, update, archive, and delete user-created reports."""

    def __init__(self, db: Database) -> None:
        """Compose the audited repo over one open database connection."""
        self._db = db
        self._repo = UserReportsRepo(db)

    def resolve(self, handle: str) -> dict[str, Any]:
        """Resolve a ``report_id`` or name to its stored row.

        Uses the shared reference ladder — stable ID, then exact name, then
        unambiguous normalized name — so an exact ``report_id`` always wins. That
        ordering is what delivers R5's collision-recovery promise: a report whose
        name is contested across tiers still has an id its owner can type.
        Archived reports resolve too; archiving hides a report from the catalog
        rather than revoking access to it.
        """
        rows = self._repo.list(include_archived=True)
        resolution = resolve_entity_reference(
            handle,
            (
                EntityCandidate(
                    entity_id=str(row["report_id"]), display_name=str(row["name"])
                )
                for row in rows
            ),
        )
        if not isinstance(resolution, ResolvedEntity):
            candidates = getattr(resolution, "candidate_ids", ())
            if candidates:
                raise UserError(
                    "Report reference is ambiguous.",
                    code=error_codes.REPORT_ID_AMBIGUOUS,
                    details={"report_id": handle, "candidates": sorted(candidates)},
                )
            raise UserError(
                "Report not found.",
                code=error_codes.REPORT_ID_NOT_FOUND,
                details={"report_id": handle},
            )
        return next(row for row in rows if row["report_id"] == resolution.entity_id)

    def create(
        self,
        *,
        name: str,
        query_sql: str,
        description: str | None = None,
        params: Sequence[ParamSpec] = (),
        actor: str,
    ) -> SaveOutcome:
        """Check the query and persist it.

        Saving requires a name and a row-returning read-only SELECT over the
        permitted schemas, nothing else.
        """
        with _counting_rejections():
            self._require_free_name(name)
            _require_bounded(
                description, field="description", limit=DESCRIPTION_MAX_LEN
            )
            _require_bounded(query_sql, field="query", limit=REPORT_QUERY_MAX_LEN)
            hidden = check_saved_query(self._db, query_sql=query_sql, params=params)
            entries = stored_params(params)
            _require_bounded_params(entries)

        event = self._repo.create(
            name=name,
            description=description,
            query_sql=query_sql,
            params=entries,
            semantics=_stored_semantics(),
            actor=actor,
        )
        report_id = _target_of(event)
        metrics.USER_REPORT_SAVES_TOTAL.labels(outcome="saved").inc()
        return SaveOutcome(report_id=report_id, name=name, hidden_columns=hidden)

    def update(
        self,
        handle: str,
        *,
        name: str | Unset = UNSET,
        description: str | None | Unset = UNSET,
        query_sql: str | Unset = UNSET,
        params: Sequence[ParamSpec] | Unset = UNSET,
        is_active: bool | Unset = UNSET,
        actor: str,
    ) -> SaveOutcome:
        """Apply a partial update, checking the query again whenever it can move.

        ``query_sql`` and ``params`` are checked as a pair whichever one changes:
        either can stop fitting the other.
        """
        # `resolve` stays outside the count: a handle that names no report is a
        # wrong target, not a refused save, and counting it would put a typo in
        # the same bucket as a rejected name.
        row = self.resolve(handle)
        report_id = str(row["report_id"])
        with _counting_rejections():
            if not isinstance(name, Unset):
                self._require_free_name(name, current_report_id=report_id)
            if not isinstance(description, Unset):
                _require_bounded(
                    description, field="description", limit=DESCRIPTION_MAX_LEN
                )
            if not isinstance(query_sql, Unset):
                _require_bounded(query_sql, field="query", limit=REPORT_QUERY_MAX_LEN)

        fields: dict[str, Any] = {
            "name": name,
            "description": description,
            "is_active": is_active,
        }
        hidden: tuple[str, ...] = ()
        if not (isinstance(query_sql, Unset) and isinstance(params, Unset)):
            fields["query_sql"] = (
                str(row["query_sql"]) if isinstance(query_sql, Unset) else query_sql
            )
            with _counting_rejections():
                effective_params = (
                    declared_params(row.get("params") or ())
                    if isinstance(params, Unset)
                    else tuple(params)
                )
                hidden = check_saved_query(
                    self._db, query_sql=fields["query_sql"], params=effective_params
                )
                fields["params"] = stored_params(effective_params)
                _require_bounded_params(fields["params"])

        self._repo.set(report_id, actor=actor, **fields)
        metrics.USER_REPORT_SAVES_TOTAL.labels(outcome="saved").inc()
        return SaveOutcome(
            report_id=report_id,
            name=str(row["name"]) if isinstance(name, Unset) else name,
            hidden_columns=hidden,
        )

    def delete(self, handle: str, *, actor: str) -> AuditEvent:
        """Remove one saved report permanently.

        There is no soft delete: the repo captures the full prior row in
        ``before_value``, so the generic undo path restores a deleted report
        exactly. ``is_active`` is user intent about visibility, not recovery.
        """
        row = self.resolve(handle)
        return self._repo.delete(str(row["report_id"]), actor=actor)

    def _require_free_name(
        self, name: str, *, current_report_id: str | None = None
    ) -> None:
        """Refuse a name held anywhere in the registry, in both directions.

        The check spans every tier because ``reports`` resolves one name across
        all three: two reports sharing a name make the catalog and its runner
        ambiguous. Defining a precedence order instead would mean a user's saved
        report changes meaning when an unrelated package is installed — a rule
        nobody can see from the catalog.
        """
        if USER_REPORT_NAME.fullmatch(name) is None:
            raise UserError(
                "That is not a valid report name.",
                code=error_codes.REPORT_NAME_INVALID,
                hint="Use lowercase letters, digits, hyphens, and underscores.",
                details={"name": name},
            )
        # Separate from the pattern, which is unanchored in length: `[a-z][a-z0-9_-]*`
        # matches a megabyte of letters. DuckDB's VARCHAR is unbounded too, so the
        # bound has to live here.
        if len(name) > IDENTIFIER_MAX_LEN:
            raise UserError(
                f"A report name may not exceed {IDENTIFIER_MAX_LEN} characters.",
                code=error_codes.REPORT_NAME_INVALID,
                details={"limit": IDENTIFIER_MAX_LEN, "length": len(name)},
            )
        existing = self._repo.find_by_name(name)
        if existing is not None and existing["report_id"] != current_report_id:
            if not existing["is_active"]:
                # An archived name stays taken because `name` is UNIQUE and the
                # row remains. Reporting a bare conflict for a report the default
                # catalog hides is the failure this branch exists to prevent.
                raise UserError(
                    "An archived report already uses that name.",
                    code=error_codes.REPORT_NAME_ARCHIVED,
                    details={"name": name, "report_id": existing["report_id"]},
                    hint=(
                        "Restore it with `moneybin reports set <id> --restore`, "
                        "or free the name with `moneybin reports delete <id>`."
                    ),
                )
            raise UserError(
                "A saved report already uses that name.",
                code=error_codes.REPORT_NAME_TAKEN,
                details={"name": name, "report_id": existing["report_id"]},
            )
        # The packaged tiers only: passing `db` here would rebuild every saved
        # report's spec to re-derive names this method already has from the repo.
        for report in get_report_catalog().list():
            if report.name == name:
                raise UserError(
                    f"That name is already held by {report.report_id}.",
                    code=error_codes.REPORT_NAME_TAKEN,
                    details={"name": name, "report_id": report.report_id},
                )


def _stored_semantics() -> dict[str, Any]:
    """The ``semantics`` column for a user query: explicitly unknown.

    ``provenance`` is stored empty on purpose. It is the one derivable field, so
    ``spec_from_row`` reads it off the SQL instead — a stored copy could drift
    from the query it claims to describe.
    """
    semantics = unknown_semantics()
    return {
        "unit": semantics.unit,
        "currency": semantics.currency,
        "sign": semantics.sign,
        "kind": semantics.kind,
        "valuation_basis": semantics.valuation_basis,
        "fx_basis": semantics.fx_basis,
        "time_basis": semantics.time_basis,
        "denominator": semantics.denominator,
        "comparison_window": semantics.comparison_window,
        "exclusions": list(semantics.exclusions),
        "provenance": [],
    }


@contextmanager
def _counting_rejections() -> Generator[None, None, None]:
    """Count every save this validation pipeline refuses, not only a bad query.

    Wrapping the pipeline rather than incrementing at each ``raise`` keeps a new
    check counted by default.

    Wraps validation, and stops before the repo write: ``rejected``
    means the *input* was refused, and a write that fails is an infrastructure
    outcome the audit path already carries.
    """
    try:
        yield
    except UserError:
        metrics.USER_REPORT_SAVES_TOTAL.labels(outcome="rejected").inc()
        raise


def _target_of(event: AuditEvent) -> str:
    """The report id a mutation audited, which the repo always sets."""
    if event.target_id is None:  # pragma: no cover — repo always sets the target
        raise ValueError("user report mutation emitted no audit target")
    return event.target_id
