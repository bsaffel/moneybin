"""Replace one ``account_id`` with another in every table that stores it.

A one-time repair for profiles from before MB-333, whose ``account_id`` can be a
source's account number (docs/specs/account-identity-resolution.md, "Replacing
ids MoneyBin did not issue"). Not a ``BaseRepo``: a full before-image per row
would write the number straight back into ``app.audit_log``. One summary row,
holding counts only, records the operation instead, and its target keeps
``system audit undo`` from restoring the old ids.
"""

from __future__ import annotations

import json
import uuid
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any, cast

from moneybin.database import Database
from moneybin.investments.cost_basis import compute_lot_id
from moneybin.investments.event_fingerprints import relationship_fingerprint
from moneybin.investments.identity import manual_identity_sql
from moneybin.privacy.redaction import ACCOUNT_KEYED_AUDIT_TARGETS
from moneybin.repositories.base import quote_ident
from moneybin.services.audit_service import AuditService
from moneybin.tables import (
    ACCOUNT_LINK_DECISIONS,
    ACCOUNT_LINKS,
    ACCOUNT_NAME_REVIEWS,
    ACCOUNT_NAMES,
    ACCOUNT_SETTINGS,
    AUDIT_LOG,
    BALANCE_ASSERTIONS,
    CATEGORIZATION_RULES,
    FCT_INVESTMENT_LOTS,
    GSHEET_CONNECTIONS,
    INVESTMENT_EVENT_MEMBERS,
    INVESTMENT_MATCH_DECISIONS,
    LOT_SELECTIONS,
    MANUAL_INVESTMENT_TRANSACTIONS,
    MANUAL_TRANSACTIONS,
    MATCH_DECISIONS,
    RULE_CONFLICTS,
    TableRef,
)

#: Every ``app`` column holding a canonical account id. A test compares this
#: with the schema, so a new column cannot be missed.
ACCOUNT_ID_COLUMNS: tuple[tuple[TableRef, str], ...] = (
    (ACCOUNT_LINKS, "account_id"),
    (ACCOUNT_LINK_DECISIONS, "provisional_account_id"),
    (ACCOUNT_LINK_DECISIONS, "candidate_account_id"),
    (ACCOUNT_NAMES, "account_id"),
    (ACCOUNT_NAME_REVIEWS, "account_id"),
    (ACCOUNT_SETTINGS, "account_id"),
    (BALANCE_ASSERTIONS, "account_id"),
    (CATEGORIZATION_RULES, "account_id"),
    (GSHEET_CONNECTIONS, "account_id"),
    (INVESTMENT_EVENT_MEMBERS, "bound_account_id"),
    (MATCH_DECISIONS, "account_id"),
    (MATCH_DECISIONS, "account_id_b"),
    (RULE_CONFLICTS, "proposed_account_id"),
)

#: Tables of hand-entered rows. Their ``account_id`` is part of ids already
#: issued for those rows, so it stays, and an account link translates it.
MANUAL_TABLES = (MANUAL_TRANSACTIONS, MANUAL_INVESTMENT_TRANSACTIONS)

#: Audit action for that link. ``prep.int_manual__investment_identity`` skips
#: it: the account is the same one, so accepted investment matches stay valid.
ALIAS_ACTION = "account_link.alias"


def _names_account(key: str) -> bool:
    return key != "source_account_key" and (
        key.startswith("account_id") or key.endswith("account_id")
    )


def _swap(value: Any, new_ids: Mapping[str, str], *, is_id: bool = False) -> Any:
    """Replace ids under account-naming keys; the same text elsewhere stays."""
    if isinstance(value, dict):
        return {
            # reconstruction_evidence.source_choices is keyed by account id.
            (new_ids.get(key, key) if is_id else key): _swap(
                item, new_ids, is_id=key == "source_choices" or _names_account(key)
            )
            for key, item in cast(dict[str, Any], value).items()
        }
    if isinstance(value, list):
        return [_swap(v, new_ids, is_id=is_id) for v in cast(list[Any], value)]
    if isinstance(value, str):
        if is_id:
            return new_ids.get(value, value)
        if value[:1] in ("{", "["):  # a JSON column captured as text
            return _swap_text(value, new_ids)
    return value


def _swap_text(text: str, new_ids: Mapping[str, str]) -> str:
    try:
        before = json.loads(text)
    except ValueError:
        return text
    after = _swap(before, new_ids)
    return text if after == before else json.dumps(after)


def _typed_amounts(leg: Mapping[str, Any]) -> dict[str, Any]:
    """A stored proposal leg with the decimals its fingerprint was made from.

    JSON holds them as text, which the fingerprint hashes differently.
    """
    return {
        key: Decimal(value)
        if key in ("quantity", "price", "amount", "fees") and value is not None
        else value
        for key, value in leg.items()
    }


class AccountIdReissueRepo:
    """The writes of one reissue. The caller owns the transaction."""

    def __init__(self, db: Database) -> None:
        """Bind the repo to an open writable database."""
        self._db = db
        self._audit = AuditService(db)

    def lot_ids(self, account_id: str, new_id: str) -> dict[str, str] | None:
        """New ids for the account's selected lots; ``None`` if one is unknown.

        A lot id is a hash that includes the account id, and only the built lots
        table says what else went into it.
        """
        selected = self._db.execute(
            f"""
            SELECT DISTINCT s.lot_id FROM {LOT_SELECTIONS.full_name} AS s
            JOIN {MANUAL_INVESTMENT_TRANSACTIONS.full_name} AS t
              ON s.investment_transaction_id
               = COALESCE(t.investment_transaction_id, t.source_transaction_id)
            WHERE t.account_id = ?
            UNION
            SELECT s.lot_id FROM {LOT_SELECTIONS.full_name} AS s
            JOIN {INVESTMENT_EVENT_MEMBERS.full_name} AS m
              USING (investment_transaction_id)
            WHERE m.bound_account_id = ? AND m.retired_at IS NULL
            """,  # noqa: S608  # TableRef constants, values parameterized
            [account_id, account_id],
        ).fetchall()
        any_selection = self._db.execute(
            f"SELECT 1 FROM {LOT_SELECTIONS.full_name} LIMIT 1"  # noqa: S608  # TableRef constant
        ).fetchone()
        if any_selection is None:
            return {}
        exists = self._db.execute(
            "SELECT 1 FROM duckdb_columns() WHERE schema_name = ? AND table_name = ?",
            [FCT_INVESTMENT_LOTS.schema, FCT_INVESTMENT_LOTS.name],
        ).fetchone()
        lots = (
            self._db.execute(
                f"""
                SELECT lot_id, security_id, acquisition_date, source_transaction_id
                FROM {FCT_INVESTMENT_LOTS.full_name} WHERE account_id = ?
                """,  # noqa: S608  # TableRef constant, value parameterized
                [account_id],
            ).fetchall()
            if exists
            else []
        )
        renamed = {
            str(lot): compute_lot_id(new_id, str(security), acquired, str(source))
            for lot, security, acquired, source in lots
        }
        return renamed if all(str(row[0]) in renamed for row in selected) else None

    def manual_generations(self) -> dict[str, tuple[str | None, str]]:
        """Each manual investment row's live account and identity generation."""
        rows = self._db.execute(
            "SELECT source_transaction_id, account_id, account_identity_generation "  # noqa: S608  # packaged model query
            f"FROM ({manual_identity_sql()})"
        ).fetchall()
        return {str(row[0]): (row[1], str(row[2])) for row in rows}

    def fold(
        self,
        old_id: str,
        owner_id: str,
        *,
        settings: Mapping[str, Any],
        actor: str,
    ) -> int:
        """Clear the way for ``old_id``'s rows to move onto an existing account.

        The account keeps its own name and settings. ``settings`` holds the ones
        only the old id had. Returns how many balance assertions were dropped
        because the account already has one for that date.
        """
        # The names go through their own repo; it handles the one-current rule.
        from moneybin.repositories.account_names_repo import AccountNamesRepo

        AccountNamesRepo(self._db).merge(
            absorbed_account_id=old_id,
            survivor_account_id=owner_id,
            actor=actor,
            in_outer_txn=True,
        )
        for table in (ACCOUNT_NAME_REVIEWS, ACCOUNT_SETTINGS):
            if not self._has_row(table, owner_id):
                continue  # the rename moves the old row as it stands
            if table is ACCOUNT_SETTINGS and settings:
                self._fill_settings(owner_id, settings, actor=actor)
            self._db.execute(
                f"DELETE FROM {table.full_name} WHERE account_id = ?",  # noqa: S608  # TableRef constant
                [old_id],
            )
        dropped = self._db.execute(
            f"""
            DELETE FROM {BALANCE_ASSERTIONS.full_name}
            WHERE account_id = ? AND assertion_date IN (
                SELECT assertion_date FROM {BALANCE_ASSERTIONS.full_name}
                WHERE account_id = ?
            ) RETURNING assertion_date
            """,  # noqa: S608  # TableRef constants, values parameterized
            [old_id, owner_id],
        ).fetchall()
        return len(dropped)

    def _has_row(self, table: TableRef, account_id: str) -> bool:
        return (
            self._db.execute(
                f"SELECT 1 FROM {table.full_name} WHERE account_id = ?",  # noqa: S608  # TableRef constant
                [account_id],
            ).fetchone()
            is not None
        )

    def _fill_settings(
        self, account_id: str, values: Mapping[str, Any], *, actor: str
    ) -> None:
        assignments = ", ".join(f"{quote_ident(column)} = ?" for column in values)
        self._db.execute(
            f"UPDATE {ACCOUNT_SETTINGS.full_name} "  # noqa: S608  # TableRef + quoted identifiers
            f"SET {assignments}, updated_at = NOW() WHERE account_id = ?",
            [*values.values(), account_id],
        )
        self._audit.record_audit_event(
            action="account_settings.set",
            target=(ACCOUNT_SETTINGS.schema, ACCOUNT_SETTINGS.name, account_id),
            before=None,
            after=None,
            actor=actor,
            context={"fields_filled": sorted(values)},
        )

    def link_manual_rows(
        self, old_id: str, account_id: str, *, live: bool, actor: str
    ) -> None:
        """Translate hand-entered rows stored under ``old_id`` with an account link.

        A merged-away account (``live`` false) gets a reversed link: it must not
        count as an account again, and its rows must come back to it, not stay on
        the survivor, if the merge is undone.
        """
        status = "accepted" if live else "reversed"
        origins = self._db.execute(
            " UNION ".join(
                f"SELECT source_type, source_origin FROM {table.full_name} "  # noqa: S608  # TableRef constants
                "WHERE account_id = $old"
                for table in MANUAL_TABLES
            ),
            {"old": old_id},
        ).fetchall()
        for source_type, source_origin in origins:
            if self._db.execute(
                f"""
                SELECT 1 FROM {ACCOUNT_LINKS.full_name}
                WHERE ref_kind = 'source_native'
                  AND source_type = ? AND source_origin = ? AND ref_value = ?
                """,  # noqa: S608  # TableRef constant, values parameterized
                [source_type, source_origin, old_id],
            ).fetchone():
                continue
            self._insert_alias(
                old_id,
                account_id,
                source_type=source_type,
                source_origin=source_origin,
                status=status,
                actor=actor,
            )

    def link_pdf_rows(self, old_id: str, account_id: str, *, actor: str) -> None:
        """Keep ``old_id`` where a PDF re-import can find it.

        A PDF transaction id hashes the account id of its day, so without the old
        one the importer cannot tell that a statement is already loaded. Always
        reversed: the old id is not a key that any statement carries.
        """
        origins = self._db.execute(
            f"""
            SELECT DISTINCT source_origin FROM {ACCOUNT_LINKS.full_name}
            WHERE ref_kind = 'source_native' AND source_type = 'pdf'
              AND account_id = ?
            """,  # noqa: S608  # TableRef constant, value parameterized
            [account_id],
        ).fetchall()
        for (source_origin,) in origins:
            self._insert_alias(
                old_id,
                account_id,
                source_type="pdf",
                source_origin=source_origin,
                status="reversed",
                actor=actor,
            )

    def _insert_alias(
        self,
        old_id: str,
        account_id: str,
        *,
        source_type: str,
        source_origin: str,
        status: str,
        actor: str,
    ) -> None:
        link_id = uuid.uuid4().hex[:12]
        self._db.execute(
            f"""
            INSERT INTO {ACCOUNT_LINKS.full_name} (
                link_id, account_id, ref_kind, ref_value, source_type,
                source_origin, status, decided_by, decided_at,
                reversed_at, reversed_by
            ) VALUES (
                $link_id, $account_id, 'source_native', $old_id, $source_type,
                $source_origin, $status, 'system', NOW(),
                CASE WHEN $status = 'reversed' THEN NOW() END,
                CASE WHEN $status = 'reversed' THEN 'system' END
            )
            """,  # noqa: S608  # TableRef constant, values parameterized
            {
                "link_id": link_id,
                "account_id": account_id,
                "old_id": old_id,
                "source_type": source_type,
                "source_origin": source_origin,
                "status": status,
            },
        )
        self._audit.record_audit_event(
            action=ALIAS_ACTION,
            target=(ACCOUNT_LINKS.schema, ACCOUNT_LINKS.name, link_id),
            before=None,
            after={
                "link_id": link_id,
                "account_id": account_id,
                "ref_kind": "source_native",
                "ref_value": old_id,
                "source_type": source_type,
                "source_origin": source_origin,
                "status": status,
            },
            actor=actor,
        )

    def replace_ids(self, new_ids: Mapping[str, str]) -> None:
        """Rewrite every stored id, in rows, JSON payloads and audit history."""
        for table, column in ACCOUNT_ID_COLUMNS:
            for old, new in new_ids.items():
                self._db.execute(
                    f"UPDATE {table.full_name} SET {quote_ident(column)} = ? "  # noqa: S608  # TableRef + quoted identifier
                    f"WHERE {quote_ident(column)} = ?",
                    [new, old],
                )
        self._replace_in_members(new_ids)
        fingerprints = self._replace_in_proposals(new_ids)
        self._replace_in_audit(new_ids)
        # Undoing a rejection needs the audited row to equal the stored one.
        self._replace_text_in_audit(INVESTMENT_MATCH_DECISIONS, fingerprints)

    def _replace_in_members(self, new_ids: Mapping[str, str]) -> None:
        for membership_id, evidence in self._db.execute(
            f"SELECT membership_id, reconstruction_evidence::VARCHAR "  # noqa: S608  # TableRef constant
            f"FROM {INVESTMENT_EVENT_MEMBERS.full_name} "
            "WHERE reconstruction_evidence IS NOT NULL"
        ).fetchall():
            swapped = _swap_text(evidence, new_ids)
            if swapped != evidence:
                self._db.execute(
                    f"UPDATE {INVESTMENT_EVENT_MEMBERS.full_name} "  # noqa: S608  # TableRef constant
                    "SET reconstruction_evidence = ? WHERE membership_id = ?",
                    [swapped, membership_id],
                )

    def _replace_in_proposals(self, new_ids: Mapping[str, str]) -> dict[str, str]:
        """Keep each stored match decision describing the same investment events.

        Returns the fingerprints that changed, old to new.
        """
        fingerprints: dict[str, str] = {}
        for proposal_id, text, stored in self._db.execute(
            f"SELECT proposal_id, proposal::VARCHAR, relationship_fingerprint "  # noqa: S608  # TableRef constant
            f"FROM {INVESTMENT_MATCH_DECISIONS.full_name}"
        ).fetchall():
            swapped = _swap_text(text, new_ids)
            if swapped == text:
                continue
            before, after = json.loads(text), json.loads(swapped)

            def fingerprint(proposal: dict[str, Any]) -> str:
                return relationship_fingerprint(
                    proposal["members"],
                    [_typed_amounts(leg) for leg in proposal["legs"]],
                    proposal["evidence"],
                    proposal.get("supersession") or (),
                )

            # A rejection holds only while its fingerprint matches the events.
            # Recompute it where the stored payload reproduces the stored one.
            new_fingerprint = (
                fingerprint(after) if fingerprint(before) == stored else stored
            )
            fingerprints[stored] = new_fingerprint
            self._db.execute(
                f"UPDATE {INVESTMENT_MATCH_DECISIONS.full_name} "  # noqa: S608  # TableRef constant
                "SET proposal = ?, relationship_fingerprint = ? WHERE proposal_id = ?",
                [
                    swapped.replace(stored, new_fingerprint),
                    new_fingerprint,
                    proposal_id,
                ],
            )
        return fingerprints

    def _replace_in_audit(self, new_ids: Mapping[str, str]) -> None:
        rows = self._db.execute(
            f"""
            SELECT audit_id, target_schema, target_table, target_id,
                   before_value::VARCHAR, after_value::VARCHAR, context_json::VARCHAR
            FROM {AUDIT_LOG.full_name}
            WHERE list_bool_or(list_transform($ids, lambda id:
                contains(CONCAT_WS(' ', target_id, before_value::VARCHAR,
                    after_value::VARCHAR, context_json::VARCHAR), id)))
            """,  # noqa: S608  # TableRef constant, values parameterized
            {"ids": list(new_ids)},
        ).fetchall()
        for audit_id, schema, table, target_id, *images in rows:
            new_target = target_id
            if target_id and (schema, table) in ACCOUNT_KEYED_AUDIT_TARGETS:
                # balance_assertions targets are "<account_id>|<date>".
                account_id, bar, rest = target_id.rpartition("|")
                if not bar:
                    account_id, rest = rest, ""
                new_target = f"{new_ids.get(account_id, account_id)}{bar}{rest}"
            swapped = [i if i is None else _swap_text(i, new_ids) for i in images]
            if new_target != target_id or swapped != images:
                self._db.execute(
                    f"UPDATE {AUDIT_LOG.full_name} SET target_id = ?, "  # noqa: S608  # TableRef constant
                    "before_value = ?, after_value = ?, context_json = ? "
                    "WHERE audit_id = ?",
                    [new_target, *swapped, audit_id],
                )

    def replace_lot_ids(self, lot_ids: Mapping[str, str]) -> None:
        """Point saved lot choices, and their undo images, at the renamed lots."""
        for old, new in lot_ids.items():
            self._db.execute(
                f"UPDATE {LOT_SELECTIONS.full_name} SET lot_id = ? WHERE lot_id = ?",  # noqa: S608  # TableRef constant
                [new, old],
            )
        # Undoing a past choice writes these images back.
        self._replace_text_in_audit(LOT_SELECTIONS, lot_ids)

    def _replace_text_in_audit(
        self, table: TableRef, replacements: Mapping[str, str]
    ) -> None:
        """Replace hashes, which nothing else can spell, in a table's audit images."""
        for old, new in replacements.items():
            self._db.execute(
                f"""
                UPDATE {AUDIT_LOG.full_name}
                SET before_value = REPLACE(before_value::VARCHAR, $old, $new),
                    after_value = REPLACE(after_value::VARCHAR, $old, $new)
                WHERE target_table = $table AND contains(
                    CONCAT_WS(' ', before_value::VARCHAR, after_value::VARCHAR), $old)
                """,  # noqa: S608  # TableRef constant, values parameterized
                {"old": old, "new": new, "table": table.name},
            )

    def carry_generations(
        self,
        before: Mapping[str, tuple[str | None, str]],
        new_ids: Mapping[str, str],
    ) -> None:
        """Keep manual investment memberships current when their account moved.

        Only a membership that matched its identity before the change is updated;
        one that had already drifted is still left for review.
        """
        after = self.manual_generations()
        for source_id, (old_account, old_generation) in before.items():
            account, generation = after[source_id]
            if generation == old_generation or account != new_ids.get(
                str(old_account), old_account
            ):
                continue
            self._db.execute(
                f"UPDATE {INVESTMENT_EVENT_MEMBERS.full_name} "  # noqa: S608  # TableRef constant
                "SET account_generation = ? WHERE source_type = 'manual' "
                "AND native_reference = ? AND retired_at IS NULL "
                "AND bound_account_id = ? AND account_generation = ?",
                [generation, source_id, account, old_generation],
            )

    def record(self, counts: Mapping[str, int], *, actor: str) -> None:
        """Record the operation, naming no old id."""
        self._audit.record_audit_event(
            action="account_id.reissue",
            target=(AUDIT_LOG.schema, AUDIT_LOG.name, "account_ids"),
            before=None,
            after=dict(counts),
            actor=actor,
        )

    def distinct_ids(self, columns: Sequence[tuple[TableRef, str]]) -> set[str]:
        """Every id stored in ``columns``."""
        rows = self._db.execute(
            " UNION ".join(
                f"SELECT {quote_ident(column)} FROM {table.full_name}"  # noqa: S608  # TableRef + quoted identifier
                for table, column in columns
            )
        ).fetchall()
        return {str(row[0]) for row in rows if row[0] is not None}
