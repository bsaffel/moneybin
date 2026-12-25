"""Audited writes to ``app.account_names`` (every name an account has had).

Per ``docs/specs/app-integrity-invariant.md`` (Invariant 10), every mutation of
this table flows through this repo, which pairs the write with an
``app.audit_log`` row. It is also the only place a handle is computed for
storage and the only thing keeping one current name per account.
See ``docs/specs/account-names.md``.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal, NamedTuple

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.extractors.account_identity import (
    MAX_ACCOUNT_NAME_LENGTH,
    FirstName,
    account_handle,
    handle_refusal,
    numbered_name,
)
from moneybin.metrics.observations import MetricObservations, record_counter
from moneybin.metrics.registry import ACCOUNT_NAMES_WRITTEN_TOTAL
from moneybin.repositories.base import BaseRepo, quote_ident
from moneybin.tables import ACCOUNT_LINKS, ACCOUNT_NAMES, TableRef

if TYPE_CHECKING:
    from moneybin.database import Database
    from moneybin.services.audit_service import AuditService

_COLUMNS = (
    "handle",
    "account_id",
    "account_name",
    "is_current",
    "created_at",
    "replaced_at",
    "updated_at",
)


def check_account_name(name: str) -> str:
    """Return a name trimmed, or refuse one no account could have."""
    name = name.strip()
    if not 1 <= len(name) <= MAX_ACCOUNT_NAME_LENGTH:
        reason = f"it must be 1-{MAX_ACCOUNT_NAME_LENGTH} characters"
    else:
        reason = handle_refusal(account_handle(name))
    if reason is not None:
        raise UserError(
            f"That cannot be an account name: {reason}.",
            code=error_codes.MUTATION_INVALID_INPUT,
            hint="Pick a different name.",
        )
    return name


class NamedAccount(NamedTuple):
    """The account a handle belongs to, and whether that name is its current one."""

    account_id: str
    is_current: bool


class AccountNamesRepo(BaseRepo):
    """Audited CRUD over ``app.account_names``."""

    repository: ClassVar[str] = "account_names"
    table_ref: ClassVar[TableRef] = ACCOUNT_NAMES
    pk_columns: ClassVar[tuple[str, ...]] = ("handle",)
    renamed_columns: ClassVar[Mapping[str, str]] = {"display_name": "account_name"}

    def __init__(
        self,
        db: Database,
        *,
        audit: AuditService | None = None,
        emit_metrics: bool = True,
        observations: MetricObservations | None = None,
    ) -> None:
        """Bind to ``db``; ``observations`` defers metrics to the outer commit."""
        super().__init__(db, audit=audit)
        self._emit_metrics = emit_metrics
        self._observations = observations

    def _count(self, origin: str) -> None:
        record_counter(
            ACCOUNT_NAMES_WRITTEN_TOTAL,
            labels={"origin": origin},
            emit_metrics=self._emit_metrics,
            observations=self._observations,
        )

    def _insert_row(self, row: dict[str, Any]) -> None:
        """Put back a name an undo removed, unless another account took it since."""
        if self._taken(row["handle"], row["account_id"]):
            raise UserError(
                "Cannot restore this account name: another account has it now.",
                code=error_codes.RECOVERY_NO_PATH,
                hint="Rename that account, or give this one a different name with "
                "`moneybin accounts set --account-name`.",
            )
        super()._insert_row(row)

    # ------------------------------------------------------------------ reads

    def _fetch_row(self, handle: str) -> dict[str, Any] | None:
        return self._fetch_one(ACCOUNT_NAMES, _COLUMNS, "handle", handle)

    def current_names(self, account_ids: Iterable[str] | None = None) -> dict[str, str]:
        """Current name by account id, for the given accounts or for all of them."""
        where, params = "", []
        if account_ids is not None:
            params = sorted({account_id for account_id in account_ids if account_id})
            if not params:
                return {}
            where = f"AND account_id IN ({', '.join('?' * len(params))})"
        rows = self._db.execute(
            f"SELECT account_id, account_name FROM {ACCOUNT_NAMES.full_name} "  # noqa: S608  # TableRef + bound placeholders
            f"WHERE is_current {where}",
            params,
        ).fetchall()
        return {str(row[0]): str(row[1]) for row in rows}

    def find(self, handle: str) -> NamedAccount | None:
        """The account that has, or used to have, this handle."""
        row = self._db.execute(
            f"SELECT account_id, is_current FROM {ACCOUNT_NAMES.full_name} "  # noqa: S608  # TableRef; value parameterized
            "WHERE handle = ?",
            [handle],
        ).fetchone()
        return NamedAccount(str(row[0]), bool(row[1])) if row else None

    def current_handles(self, *, limit: int) -> list[str]:
        """Handles accounts have now, in order."""
        rows = self._db.execute(
            f"SELECT handle FROM {ACCOUNT_NAMES.full_name} "  # noqa: S608  # TableRef; value parameterized
            "WHERE is_current ORDER BY handle LIMIT ?",
            [limit],
        ).fetchall()
        return [str(row[0]) for row in rows]

    def current_name(self, account_id: str) -> str | None:
        """The account's current name; ``None`` when it has none yet."""
        return self.current_names([account_id]).get(account_id)

    def _rows_for(self, account_id: str) -> list[dict[str, Any]]:
        columns = ", ".join(quote_ident(column) for column in _COLUMNS)
        rows = self._db.execute(
            f"SELECT {columns} FROM {ACCOUNT_NAMES.full_name} "  # noqa: S608  # TableRef + quoted literal columns
            "WHERE account_id = ? ORDER BY handle",
            [account_id],
        ).fetchall()
        return [dict(zip(_COLUMNS, row, strict=True)) for row in rows]

    def _taken(self, handle: str, account_id: str) -> bool:
        """Whether another account has, or had, this handle or uses it as its id."""
        row = self._db.execute(
            f"""
            SELECT 1 FROM {ACCOUNT_NAMES.full_name}
            WHERE (handle = ? AND account_id <> ?) OR account_id = ?
            UNION ALL
            SELECT 1 FROM {ACCOUNT_LINKS.full_name} WHERE account_id = ?
            LIMIT 1
            """,  # noqa: S608  # TableRef constants; values parameterized
            [handle, account_id, handle, handle],
        ).fetchone()
        return row is not None

    def _free_name(
        self, base: str, account_id: str, *, reserved: Collection[str] = ()
    ) -> str:
        name, number = base, 1
        while account_handle(name) in reserved or self._taken(
            account_handle(name), account_id
        ):
            number += 1
            name = numbered_name(base, number)
        return name

    def suggest(self, first: FirstName, *, reserved: set[str]) -> str:
        """The name an account not yet created would get; writes nothing.

        ``reserved`` holds the handles already suggested for the same file, and
        gains this one.
        """
        name = first.name
        if first.origin != "confirmed":
            name = self._free_name(name, "", reserved=reserved)
        reserved.add(account_handle(name))
        return name

    def validate(self, name: str, *, account_id: str = "") -> str:
        """Return a person's name for an account trimmed, or refuse it.

        Raises ``UserError`` (``MUTATION_INVALID_INPUT``) naming the rule that
        failed, with a free name when the problem is that this one is taken.
        """
        name = check_account_name(name)
        handle = account_handle(name)
        if self._taken(handle, account_id):
            raise UserError(
                "Another account has, or used to have, that name.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint=f"Pick a different name, such as "
                f"{self._free_name(name, account_id)!r}.",
            )
        return name

    # ----------------------------------------------------------------- writes

    def assign_first(
        self,
        account_id: str,
        first: FirstName,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> tuple[str, bool]:
        """Give a new account its first name; return it and whether to ask about it.

        A name a person gave is refused when it is taken. One MoneyBin wrote
        takes the next free number instead, so an import never fails over it.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            if first.origin == "confirmed":
                name = self.validate(first.name, account_id=account_id)
            else:
                name = self._free_name(first.name, account_id)
            self._make_current(account_id, name, actor=actor)
        self._count(first.origin)
        return name, first.ask or (first.origin != "confirmed" and name != first.name)

    def rename(
        self,
        account_id: str,
        name: str,
        *,
        actor: str,
        in_outer_txn: bool = False,
    ) -> str:
        """Make ``name`` the account's current name; its old one keeps resolving.

        A former name of the same account becomes current again. Returns the
        stored name; writes nothing when it is already current as spelled.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            name = self.validate(name, account_id=account_id)
            changed = self._make_current(account_id, name, actor=actor)
        if changed:
            self._count("renamed")
        return name

    def merge(
        self,
        *,
        absorbed_account_id: str,
        survivor_account_id: str,
        keep: Literal["survivor", "absorbed"] = "survivor",
        actor: str,
        in_outer_txn: bool = False,
    ) -> None:
        """Move every name of the absorbed account to the survivor.

        ``keep`` picks whose current name stays current. The other becomes a
        former name. A survivor with no name takes the absorbed account's.
        """
        with self._transaction(in_outer_txn=in_outer_txn):
            survivor = [
                r for r in self._rows_for(survivor_account_id) if r["is_current"]
            ]
            absorbed = self._rows_for(absorbed_account_id)
            take = (keep == "absorbed" or not survivor) and any(
                row["is_current"] for row in absorbed
            )
            now = self._now()
            if take:
                for row in survivor:
                    self._update(
                        row["handle"],
                        {"is_current": False, "replaced_at": now},
                        action="account_name.merge",
                        actor=actor,
                    )
            for row in absorbed:
                values: dict[str, Any] = {"account_id": survivor_account_id}
                if row["is_current"] and not take:
                    values |= {"is_current": False, "replaced_at": now}
                self._update(
                    row["handle"], values, action="account_name.merge", actor=actor
                )

    def _make_current(self, account_id: str, name: str, *, actor: str) -> bool:
        handle = account_handle(name)
        rows = {row["handle"]: row for row in self._rows_for(account_id)}
        now = self._now()
        for row in rows.values():
            if row["is_current"] and row["handle"] != handle:
                self._update(
                    row["handle"],
                    {"is_current": False, "replaced_at": now},
                    action="account_name.set",
                    actor=actor,
                )
        existing = rows.get(handle)
        if existing is not None:
            if existing["is_current"] and existing["account_name"] == name:
                return False
            self._update(
                handle,
                {"account_name": name, "is_current": True, "replaced_at": None},
                action="account_name.set",
                actor=actor,
            )
            return True
        self._db.execute(
            f"""
            INSERT INTO {ACCOUNT_NAMES.full_name}
                (handle, account_id, account_name, is_current,
                 created_at, replaced_at, updated_at)
            VALUES (?, ?, ?, TRUE, ?, NULL, ?)
            """,  # noqa: S608  # TableRef; values parameterized
            [handle, account_id, name, now, now],
        )
        self._emit_audit(
            action="account_name.set",
            target=(*self._audit_target, handle),
            before=None,
            after=self._serialize_for_audit(self._fetch_row(handle)),
            actor=actor,
        )
        return True

    def _update(
        self, handle: str, values: Mapping[str, Any], *, action: str, actor: str
    ) -> None:
        before = self._require(self._fetch_row(handle), "handle", handle)
        assignments = {**values, "updated_at": self._now()}
        set_sql = ", ".join(f"{quote_ident(column)} = ?" for column in assignments)
        self._db.execute(
            f"UPDATE {ACCOUNT_NAMES.full_name} SET {set_sql} WHERE handle = ?",  # noqa: S608  # TableRef + quoted code-supplied columns
            [*assignments.values(), handle],
        )
        self._emit_audit(
            action=action,
            target=(*self._audit_target, handle),
            before=self._serialize_for_audit(before),
            after=self._serialize_for_audit(self._fetch_row(handle)),
            actor=actor,
        )

    def _now(self) -> Any:
        return self._db.execute("SELECT NOW()::TIMESTAMPTZ").fetchone()[0]  # type: ignore[index]  # NOW() always returns a row
