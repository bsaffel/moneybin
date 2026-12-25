# src/moneybin/services/account_service.py
"""Account and balance service.

Business logic for account listing and balance retrieval. Consumed by
both MCP tools and CLI commands.
"""

from __future__ import annotations

import csv
import dataclasses
import io
import logging
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from difflib import SequenceMatcher, get_close_matches
from functools import lru_cache
from importlib import resources
from typing import TYPE_CHECKING, Any, Literal, cast

from moneybin import error_codes
from moneybin.database import Database, has_column
from moneybin.errors import UserError
from moneybin.extractors.account_identity import (
    account_handle,
    normalize_account_identifier,
)
from moneybin.investments.source_overlap import (
    INVESTMENT_SOURCE_TYPES,
    investment_source_evidence,
    source_adjective,
    trade_count_phrase,
)
from moneybin.metrics.registry import ACCOUNT_REFERENCES_TOTAL
from moneybin.privacy.payloads.accounts import (
    AccountDetail,
    AccountListPayload,
    AccountResolutionItem,
    AccountResolvePayload,
    AccountSummary,
    AccountSummaryStats,
)
from moneybin.services._validators import validate_currency_code
from moneybin.services.account_resolution_types import (
    is_a_name,
)
from moneybin.services.audit_service import AuditService
from moneybin.services.mutation_context import current_surface
from moneybin.services.profile_settings_service import ProfileSettingsService
from moneybin.sqlmesh_freshness import restating_columns
from moneybin.tables import (
    ACCOUNT_LINKS,
    ACCOUNT_SETTINGS,
    DIM_ACCOUNTS,
    FCT_TRANSACTIONS,
    TABULAR_ACCOUNTS,
)

if TYPE_CHECKING:
    from moneybin.investments.source_choice import SourceChoicePreview

logger = logging.getLogger(__name__)

# Sentinel for explicit field-clearing in settings_update.
# Distinct from None ("no change") and from a real value ("write this value").
CLEAR: object = object()

# "5678", "****5678", "x5678", "...5678": a query that gives only a last four.
_LAST_FOUR_QUERY = re.compile(r"[\s*•xX.…-]*(\d{4})")
# Below the shared match threshold: a last four alone needs confirming.
_LAST_FOUR_CONFIDENCE = 0.5


# Plaid's documented account subtype list (https://plaid.com/docs/api/accounts/).
# Open vocabulary in this project — soft-validated, never blocking.
PLAID_CANONICAL_SUBTYPES: frozenset[str] = frozenset({
    # depository
    "checking",
    "savings",
    "hsa",
    "cd",
    "money market",
    "paypal",
    "prepaid",
    "cash management",
    "ebt",
    # credit
    "credit card",
    "paypal credit",
    # loan
    "auto",
    "business",
    "commercial",
    "construction",
    "consumer",
    "home equity",
    "loan",
    "mortgage",
    "overdraft",
    "line of credit",
    "student",
    # investment
    "401a",
    "401k",
    "403b",
    "457b",
    "529",
    "brokerage",
    "cash isa",
    "education savings account",
    "fixed annuity",
    "gic",
    "health reimbursement arrangement",
    "ira",
    "isa",
    "keogh",
    "lif",
    "life insurance",
    "lira",
    "lrif",
    "lrsp",
    "mutual fund",
    "non-taxable brokerage account",
    "other",
    "other annuity",
    "other insurance",
    "pension",
    "plan",
    "prif",
    "profit sharing plan",
    "qshr",
    "rdsp",
    "resp",
    "retirement",
    "rlif",
    "roth",
    "roth 401k",
    "rrif",
    "rrsp",
    "sarsep",
    "sep ira",
    "simple ira",
    "sipp",
    "stock plan",
    "tfsa",
    "trust",
    "ugma",
    "utma",
    "variable annuity",
})

# "business" also appears in PLAID_CANONICAL_SUBTYPES (loan category) — overlap is intentional.
PLAID_CANONICAL_HOLDER_CATEGORIES: frozenset[str] = frozenset({
    "personal",
    "business",
    "joint",
})

# Closed vocabulary (unlike the open Plaid-parity sets above) — mirrors the
# app.account_settings.default_cost_basis_method CHECK constraint (V034).
# Hard-validated in settings_update(); the DB CHECK is the backstop.
COST_BASIS_METHODS: frozenset[str] = frozenset({
    "fifo",
    "hifo",
    "specific",
    "average",
})


@lru_cache(maxsize=1)
def canonical_account_types() -> frozenset[str]:
    """Canonical type values from the same registry the staging models use."""
    raw = (
        resources
        .files("moneybin")
        .joinpath("sqlmesh/models/seeds/account_type_map.csv")
        .read_text()
    )
    return frozenset(row["account_type"] for row in csv.DictReader(io.StringIO(raw)))


def is_canonical_subtype(value: str) -> bool:
    """Whether the value matches Plaid's documented subtype list (case-insensitive)."""
    return value.lower() in PLAID_CANONICAL_SUBTYPES


def is_canonical_holder_category(value: str) -> bool:
    """Whether the value matches the canonical holder-category set."""
    return value.lower() in PLAID_CANONICAL_HOLDER_CATEGORIES


def suggest_subtype(value: str) -> str | None:
    """Suggest a canonical subtype near-match; None if no close match."""
    matches = get_close_matches(
        value.lower(), PLAID_CANONICAL_SUBTYPES, n=1, cutoff=0.75
    )
    return matches[0] if matches else None


def suggest_holder_category(value: str) -> str | None:
    """Suggest a canonical holder-category near-match; None if no close match."""
    matches = get_close_matches(
        value.lower(), PLAID_CANONICAL_HOLDER_CATEGORIES, n=1, cutoff=0.75
    )
    return matches[0] if matches else None


_LAST_FOUR_RE = re.compile(r"^[0-9]{4}$")

#: Free-text settings fields normalized before validation. ``core.dim_accounts``
#: reads every one of them with no ``TRIM``, so padding stored here is padding
#: rendered inside an account's name -- while the Python mirror
#: (``extractors/account_identity.py::_stated``) trims, which is exactly how
#: the announced name and the stored one come to disagree. Normalizing once at
#: this boundary keeps both readers on the same string instead of asking each to
#: defend itself. ``last_four`` and ``currency_code`` are absent because their
#: patterns are anchored and reject padding outright; a whitespace-only value
#: strips to ``""`` and fails the same length check ``""`` already failed.
_TRIMMED_SETTING_FIELDS = (
    "account_name",
    "official_name",
    "account_subtype",
    "holder_category",
)

#: Ledger settings ``settings_update`` stamps with a change time. The source
#: choice and archive state stamp their own times beside their special cases.
_LEDGER_CHANGE_STAMPS = (
    ("account_type", "account_type_changed_at"),
    ("account_subtype", "account_subtype_changed_at"),
    ("currency_code", "currency_code_changed_at"),
    ("default_cost_basis_method", "default_cost_basis_method_changed_at"),
)


def normalize_setting_text(value: str) -> str:
    """A free-text setting as ``app.account_settings`` will hold it.

    Public because two surfaces judge a value's canonical spelling *before* the
    write that normalizes it -- ``settings_update`` and ``accounts set`` -- and
    both have to ask about the stored spelling. Sharing one function is what
    keeps a warning from naming a string the database does not hold.
    """
    return value.strip()


def _stored_text(value: str | None) -> str | None:
    """A stored free-text column, with a blank read as the absence it meant.

    A row written before this module trimmed can hold ``"   "``: valid then
    against an untrimmed length check, empty by the time that same check runs
    now. ``AccountSettings`` validates on construction expressly so a row from
    a looser era still reads, and ``_load_settings`` is the only way back to
    one -- so raising here would lock the account out of every settings mutator
    rather than merely refuse the blank. A blank is what an absent value looked
    like before ``None`` was the only spelling for it.
    """
    if value is None:
        return None
    return normalize_setting_text(value) or None


# Bucket label for a NULL account_type or account_subtype in summary() to represent accounts with
# NULL account_subtype. MCP/CLI consumers see this string in the dict keys.
_UNSET_LABEL = "<unset>"

# Audit context key: the caller named include_in_net_worth in this write.
# A full-row snapshot cannot tell an explicit value from an untouched one;
# doctor's account_archive_intent_ambiguous reads this to settle an account.
INCLUDE_DECISION_MARKER = "confirms_include_in_net_worth"


@dataclass(frozen=True, slots=True)
class AccountSettings:
    """Per-account settings record. Validated at construction.

    Validation lives here (not in SQL CHECK constraints) so historical rows
    written before tighter rules can still be read.
    """

    account_id: str
    account_name: str | None = None
    official_name: str | None = None
    last_four: str | None = None
    account_subtype: str | None = None
    holder_category: str | None = None
    currency_code: str | None = None
    credit_limit: Decimal | None = None
    archived: bool = False
    archived_at: date | None = None
    include_in_net_worth: bool = True
    default_cost_basis_method: str | None = None
    account_type: str | None = None
    investment_source_type: str | None = None
    investment_source_type_changed_at: datetime | None = None
    archived_changed_at: datetime | None = None
    account_type_changed_at: datetime | None = None
    account_subtype_changed_at: datetime | None = None
    currency_code_changed_at: datetime | None = None
    default_cost_basis_method_changed_at: datetime | None = None

    @property
    def handle(self) -> str | None:
        """The typeable form of the account's name."""
        return account_handle(self.account_name) if self.account_name else None

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a plain dict for JSON / envelope transport."""
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "official_name": self.official_name,
            "last_four": self.last_four,
            "account_subtype": self.account_subtype,
            "account_type": self.account_type,
            "holder_category": self.holder_category,
            "currency_code": self.currency_code,
            "credit_limit": self.credit_limit,
            "archived": self.archived,
            "archived_at": self.archived_at,
            "include_in_net_worth": self.include_in_net_worth,
            "default_cost_basis_method": self.default_cost_basis_method,
            "investment_source_type": self.investment_source_type,
            "investment_source_type_changed_at": self.investment_source_type_changed_at,
            "archived_changed_at": self.archived_changed_at,
            "account_type_changed_at": self.account_type_changed_at,
            "account_subtype_changed_at": self.account_subtype_changed_at,
            "currency_code_changed_at": self.currency_code_changed_at,
            "default_cost_basis_method_changed_at": (
                self.default_cost_basis_method_changed_at
            ),
        }

    def __post_init__(self) -> None:
        """Normalize free text, then validate string lengths and formats."""
        if not self.account_id:
            raise ValueError("account_id is required")
        for field_name in _TRIMMED_SETTING_FIELDS:
            value: str | None = getattr(self, field_name)
            if value is not None:
                object.__setattr__(self, field_name, normalize_setting_text(value))
        if self.account_name is not None:
            if not 1 <= len(self.account_name) <= 80:
                raise ValueError("account_name must be 1-80 characters")
        if self.official_name is not None:
            if not 1 <= len(self.official_name) <= 200:
                raise ValueError("official_name must be 1-200 characters")
        if self.last_four is not None and not _LAST_FOUR_RE.match(self.last_four):
            raise ValueError("last_four must be exactly 4 digits")
        if self.account_type is not None:
            normalized_type = self.account_type.strip().lower()
            if normalized_type not in canonical_account_types():
                raise ValueError("account_type must be a canonical registry type")
            object.__setattr__(self, "account_type", normalized_type)
        if self.account_subtype is not None:
            if not 1 <= len(self.account_subtype) <= 32:
                raise ValueError("account_subtype must be 1-32 characters")
        if self.holder_category is not None:
            if not 1 <= len(self.holder_category) <= 32:
                raise ValueError("holder_category must be 1-32 characters")
        if self.currency_code is not None:
            validate_currency_code(self.currency_code)
        if self.credit_limit is not None and self.credit_limit < Decimal("0"):
            raise ValueError("credit_limit must be non-negative")


_LISTED_HANDLES_CAP = 25


class AccountNotFoundError(UserError):
    """No account has the given id, name or handle; lists handles that exist.

    The reference can be an account number, so it rides ``hint``, which is never
    logged, and ``message`` stays free of it.
    """

    def __init__(self, query: str, handles: list[str]) -> None:
        """Store the failed query and up to :data:`_LISTED_HANDLES_CAP` handles."""
        self.query = query
        self.handles = handles[:_LISTED_HANDLES_CAP]
        # The query fetches one more than the cap, to tell when it cut the list.
        suffix = " (and others, see hint)" if len(handles) > len(self.handles) else ""
        known = ", ".join(self.handles) or "none yet"
        super().__init__(
            f"No account matches that name, handle or id. Known accounts: {known}{suffix}",
            code=error_codes.ACCOUNT_NOT_FOUND,
            hint=f"You gave {query!r}. Run 'moneybin accounts list' to see every account.",
        )


@dataclass(frozen=True, slots=True)
class AccountResolution:
    """A single fuzzy-match candidate from AccountService.resolve().

    See docs/specs/moneybin-mcp.md §accounts_resolve.
    """

    account_id: str
    account_name: str
    account_subtype: str | None
    institution_name: str | None
    confidence: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize to plain dict for JSON / envelope transport."""
        return {
            "account_id": self.account_id,
            "account_name": self.account_name,
            "account_subtype": self.account_subtype,
            "institution_name": self.institution_name,
            "confidence": round(self.confidence, 3),
        }


def assert_account_exists(db: Database, account_id: str) -> None:
    """Raise UserError if account_id is not in core.dim_accounts.

    Module-level helper shared by services that need to validate account
    existence before mutating per-account state. Keeps the not_found path
    in one place across AccountService, BalanceService, and future siblings.
    """
    row = db.execute(
        f"SELECT 1 FROM {DIM_ACCOUNTS.full_name} WHERE account_id = ? LIMIT 1",
        [account_id],
    ).fetchone()
    if row is None:
        raise UserError(
            f"Account not found: {account_id}", code=error_codes.ACCOUNT_NOT_FOUND
        )


class AccountService:
    """Account and balance operations.

    All methods return typed payload dataclasses with Annotated field markers.
    """

    def __init__(self, db: Database, *, audit: AuditService | None = None) -> None:
        """Initialize AccountService with an open Database connection.

        Composes :class:`AccountSettingsRepo` for audited ``app.account_settings``
        writes (Invariant 10); the repo shares this service's ``AuditService`` so
        its writes participate in any caller-opened transaction.
        """
        # Deferred to break a circular import. `services/__init__` eagerly imports
        # this module; the repo's `base` imports `services.audit_service`, which
        # triggers `services/__init__`. When the repo is imported *first* (e.g. a
        # repo test module: repo → base → audit_service → services/__init__ →
        # account_service → repo, still mid-init), a module-level import here fails
        # with "partially initialized module". budget_service can import its repo
        # at module level only because it is NOT re-exported by services/__init__.
        from moneybin.repositories.account_name_reviews_repo import (
            AccountNameReviewsRepo,
        )
        from moneybin.repositories.account_names_repo import AccountNamesRepo
        from moneybin.repositories.account_settings_repo import (
            AccountSettingsRepo,
        )

        self._db = db
        self._audit = audit if audit is not None else AuditService(db)
        self._settings_repo = AccountSettingsRepo(db, audit=self._audit)
        self._names = AccountNamesRepo(db, audit=self._audit)
        self._name_reviews = AccountNameReviewsRepo(db, audit=self._audit)

    def _assert_account_exists(self, account_id: str) -> None:
        """Raise UserError if account_id is not in core.dim_accounts."""
        assert_account_exists(self._db, account_id)

    def _load_settings(self, account_id: str) -> AccountSettings | None:
        """Load settings for an account; ``None`` if no row exists (read, free).

        ``archived_at`` is projected only when the live ``app.account_settings``
        catalog has it -- see the matching comment in ``list_accounts``. A
        profile opened with ``no_auto_upgrade=True`` (config.py's documented
        operator mode) skips V063 -- the migration that added this column --
        forever, not just until the next migration run: ``Database.__init__``
        calls ``init_schemas()`` (``CREATE TABLE IF NOT EXISTS``, a no-op on an
        existing table) unconditionally, before the ``no_auto_upgrade`` branch
        decides whether to run pending migrations at all. An unconditional
        ``SELECT archived_at`` would raise a raw ``duckdb.BinderException``
        the moment any settings write (``accounts set``) reaches this read.
        """
        has_archived_at = has_column(self._db, ACCOUNT_SETTINGS, "archived_at")
        has_account_type = has_column(self._db, ACCOUNT_SETTINGS, "account_type")
        # Later fields can be absent on a no_auto_upgrade profile.
        later_fields = [
            c
            for c in (
                "investment_source_type",
                "investment_source_type_changed_at",
                "archived_changed_at",
                "account_type_changed_at",
                "account_subtype_changed_at",
                "currency_code_changed_at",
                "default_cost_basis_method_changed_at",
            )
            if has_column(self._db, ACCOUNT_SETTINGS, c)
        ]
        fields = [
            "account_id",
            "official_name",
            "last_four",
            "account_subtype",
            "holder_category",
            "currency_code",
            "credit_limit",
            "archived",
            *(["archived_at"] if has_archived_at else []),
            "include_in_net_worth",
            "default_cost_basis_method",
            *(["account_type"] if has_account_type else []),
            *later_fields,
        ]
        field_list = ", ".join(fields)
        row = self._db.execute(
            f"""
            SELECT {field_list}
            FROM {ACCOUNT_SETTINGS.full_name}
            WHERE account_id = ?
            """,  # field list is allowlisted above (literal strings)
            [account_id],
        ).fetchone()
        if row is None:
            return None
        r = dict(zip(fields, row, strict=True))
        return AccountSettings(
            account_id=r["account_id"],
            account_name=self._names.current_name(account_id),
            official_name=_stored_text(r["official_name"]),  # type: ignore[arg-type]
            last_four=r["last_four"],  # type: ignore[arg-type]
            account_subtype=_stored_text(r["account_subtype"]),  # type: ignore[arg-type]
            holder_category=_stored_text(r["holder_category"]),  # type: ignore[arg-type]
            currency_code=r["currency_code"],  # type: ignore[arg-type]
            credit_limit=r["credit_limit"],  # type: ignore[arg-type]
            archived=r["archived"],  # type: ignore[arg-type]
            archived_at=r.get("archived_at"),  # type: ignore[arg-type]
            include_in_net_worth=r["include_in_net_worth"],  # type: ignore[arg-type]
            default_cost_basis_method=r["default_cost_basis_method"],  # type: ignore[arg-type]
            account_type=r.get("account_type"),  # type: ignore[arg-type]
            investment_source_type=r.get("investment_source_type"),  # type: ignore[arg-type]
            investment_source_type_changed_at=r.get(
                "investment_source_type_changed_at"
            ),  # type: ignore[arg-type]
            archived_changed_at=r.get("archived_changed_at"),  # type: ignore[arg-type]
            account_type_changed_at=r.get("account_type_changed_at"),
            account_subtype_changed_at=r.get("account_subtype_changed_at"),
            currency_code_changed_at=r.get("currency_code_changed_at"),  # type: ignore[arg-type]
            default_cost_basis_method_changed_at=r.get(
                "default_cost_basis_method_changed_at"
            ),  # type: ignore[arg-type]
        )

    def investment_source_type(self, account_id: str) -> str | None:
        """The account's chosen investment source; ``None`` when none is set.

        Also ``None`` on a catalog that predates V069 (no column to read).
        """
        if not has_column(self._db, ACCOUNT_SETTINGS, "investment_source_type"):
            return None
        row = self._db.execute(
            f"SELECT investment_source_type FROM {ACCOUNT_SETTINGS.full_name} "  # TableRef constant
            "WHERE account_id = ?",
            [account_id],
        ).fetchone()
        return None if row is None else row[0]

    def investment_source_confirmation(self, account_id: str) -> str | None:
        """What the ledger uses and ignores; ``None`` with no trades and no choice."""
        evidence = investment_source_evidence(self._db, [account_id]).get(
            account_id, []
        )
        choice = self.investment_source_type(account_id)
        if not evidence:
            if choice is None:
                return None
            return f"Using {source_adjective(choice)} trades (none yet)"
        if choice is None:
            return "Using every source: " + ", ".join(
                trade_count_phrase(e) for e in evidence
            )
        kept = (
            ", ".join(
                trade_count_phrase(e) for e in evidence if e.source_type == choice
            )
            or f"{source_adjective(choice)} trades (none yet)"
        )
        ignored = ", ".join(
            trade_count_phrase(e) for e in evidence if e.source_type != choice
        )
        if not ignored:
            return f"Using {kept}"
        return f"Using {kept}; ignoring {ignored} (kept, not deleted)"

    def list_accounts(
        self,
        *,
        include_archived: bool = False,
        type_filter: str | None = None,
    ) -> AccountListPayload:
        """List accounts. Hides archived by default.

        The ``redacted`` kwarg is removed — the middleware handles CRITICAL field
        masking uniformly via ``Annotated[T, DataClass.X]`` metadata on
        ``AccountSummary``. All fields are always returned; middleware masks as needed.
        """
        where_clauses: list[str] = []
        params: list[object] = []
        if not include_archived:
            where_clauses.append("archived = FALSE")
        if type_filter is not None:
            where_clauses.append(
                "(UPPER(account_type) = UPPER(?) OR LOWER(account_subtype) = LOWER(?))"
            )
            params.extend([type_filter, type_filter])
        where_sql = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

        # Field list is constructed from literal strings (not user input).
        # archived_at is projected only when the live core.dim_accounts
        # catalog has it: a read-only open (accounts_list's own path) skips
        # migrations and model materialization entirely, so an existing
        # profile whose dim_accounts predates this column would otherwise
        # hit a raw DuckDB binder error before a `transform apply` ever
        # rebuilds it. Absent means "not yet migrated" -- None, not a guess.
        has_archived_at = has_column(self._db, DIM_ACCOUNTS, "archived_at")
        fields = [
            "account_id",
            "account_name",
            "institution_name",
            "account_type",
            "account_subtype",
            "holder_category",
            "currency_code",
            "archived",
            *(["archived_at"] if has_archived_at else []),
            "include_in_net_worth",
            "last_four",
            "credit_limit",
        ]
        fields.extend(
            name
            for name in ("account_type_override", "source_account_type", "handle")
            if has_column(self._db, DIM_ACCOUNTS, name)
        )
        field_list = ", ".join(fields)
        sql = f"""
            SELECT {field_list}
            FROM {DIM_ACCOUNTS.full_name}
            {where_sql}
            ORDER BY institution_name, account_type, account_id
        """  # field list is allowlisted above (literal strings)
        rows = self._db.execute(sql, params).fetchall()
        account_summaries: list[AccountSummary] = []
        for row in rows:
            r = dict(zip(fields, row, strict=True))
            account_summaries.append(
                AccountSummary(
                    account_id=str(r["account_id"]),
                    account_name=r["account_name"],  # type: ignore[arg-type]
                    institution_name=r["institution_name"],  # type: ignore[arg-type]
                    account_type=r["account_type"],  # type: ignore[arg-type]
                    account_type_override=r.get("account_type_override"),  # type: ignore[arg-type]
                    source_account_type=r.get("source_account_type"),  # type: ignore[arg-type]
                    account_subtype=r["account_subtype"],  # type: ignore[arg-type]
                    holder_category=r["holder_category"],  # type: ignore[arg-type]
                    currency_code=r["currency_code"],  # type: ignore[arg-type]
                    archived=bool(r["archived"]),
                    archived_at=r.get("archived_at"),  # type: ignore[arg-type]
                    include_in_net_worth=bool(r["include_in_net_worth"]),
                    last_four=r["last_four"],  # type: ignore[arg-type]
                    credit_limit=r["credit_limit"],  # type: ignore[arg-type]
                    handle=r.get("handle"),  # type: ignore[arg-type]
                )
            )
        logger.info(f"Listed {len(account_summaries)} accounts")
        return AccountListPayload(rows=account_summaries)

    def get_account(self, account_id: str) -> AccountDetail | None:
        """Single account record with full settings + dim record. None if not found.

        Returns full fields including all CRITICAL-tier values (last_four,
        credit_limit, routing_number). The middleware masks CRITICAL fields
        via ``Annotated[T, DataClass.X]`` metadata on ``AccountDetail``.
        """
        # archived_at is projected only when the live core.dim_accounts
        # catalog has it -- see the matching comment in list_accounts.
        has_archived_at = has_column(self._db, DIM_ACCOUNTS, "archived_at")
        # Same drift guard for the V069 column on a dim_accounts not yet rebuilt.
        has_source_choice = has_column(self._db, DIM_ACCOUNTS, "investment_source_type")
        fields = [
            "account_id",
            "account_name",
            "institution_name",
            "account_type",
            "account_subtype",
            "holder_category",
            "currency_code",
            "last_four",
            "credit_limit",
            "archived",
            *(["archived_at"] if has_archived_at else []),
            "include_in_net_worth",
            *(["investment_source_type"] if has_source_choice else []),
            "source_type",
            "routing_number",
            "official_name",
        ]
        fields.extend(
            name
            for name in ("account_type_override", "source_account_type", "handle")
            if has_column(self._db, DIM_ACCOUNTS, name)
        )
        field_list = ", ".join(fields)
        row = self._db.execute(
            f"""
            SELECT {field_list}
            FROM {DIM_ACCOUNTS.full_name}
            WHERE account_id = ?
            """,  # field list is allowlisted above (literal strings)
            [account_id],
        ).fetchone()
        if row is None:
            return None
        r = dict(zip(fields, row, strict=True))
        return AccountDetail(
            account_id=str(r["account_id"]),
            account_name=r["account_name"],  # type: ignore[arg-type]
            official_name=r["official_name"],  # type: ignore[arg-type]
            institution_name=r["institution_name"],  # type: ignore[arg-type]
            account_type=r["account_type"],  # type: ignore[arg-type]
            account_type_override=r.get("account_type_override"),  # type: ignore[arg-type]
            source_account_type=r.get("source_account_type"),  # type: ignore[arg-type]
            account_subtype=r["account_subtype"],  # type: ignore[arg-type]
            holder_category=r["holder_category"],  # type: ignore[arg-type]
            currency_code=r["currency_code"],  # type: ignore[arg-type]
            last_four=r["last_four"],  # type: ignore[arg-type]
            routing_number=r["routing_number"],  # type: ignore[arg-type]
            credit_limit=r["credit_limit"],  # type: ignore[arg-type]
            archived=bool(r["archived"]),
            archived_at=r.get("archived_at"),  # type: ignore[arg-type]
            include_in_net_worth=bool(r["include_in_net_worth"]),
            investment_source_type=r.get("investment_source_type"),  # type: ignore[arg-type]
            source_type=r["source_type"],  # type: ignore[arg-type]
            handle=r.get("handle"),  # type: ignore[arg-type]
        )

    def summary(self) -> AccountSummaryStats:
        """Aggregate snapshot for accounts_summary tool / accounts://summary resource."""
        row = self._db.execute(
            f"""
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE archived) AS archived,
                COUNT(*) FILTER (WHERE NOT include_in_net_worth) AS excluded
            FROM {DIM_ACCOUNTS.full_name}
            """
        ).fetchone()
        # COUNT(*) always returns one row; guard is for type narrowing only.
        if row is None:  # pragma: no cover
            total, archived, excluded = 0, 0, 0
        else:
            total, archived, excluded = row[0], row[1], row[2]

        by_type: dict[str, int] = dict(
            self._db.execute(
                f"""
                SELECT COALESCE(account_type, ?), COUNT(*)
                FROM {DIM_ACCOUNTS.full_name}
                WHERE NOT archived
                GROUP BY 1
                """,
                [_UNSET_LABEL],
            ).fetchall()
        )
        by_subtype: dict[str, int] = dict(
            self._db.execute(
                f"""
                SELECT COALESCE(account_subtype, ?), COUNT(*)
                FROM {DIM_ACCOUNTS.full_name}
                WHERE NOT archived
                GROUP BY 1
                """,
                [_UNSET_LABEL],
            ).fetchall()
        )
        recent_row = self._db.execute(
            f"""
            SELECT COUNT(DISTINCT account_id)
            FROM {FCT_TRANSACTIONS.full_name}
            WHERE transaction_date >= ?::DATE - INTERVAL '30' DAY
            """,
            [ProfileSettingsService(self._db).today()],
        ).fetchone()
        recent = recent_row[0] if recent_row is not None else 0  # pragma: no cover

        logger.info(f"Summary: {total} total accounts, {archived} archived")
        return AccountSummaryStats(
            total_accounts=total,
            count_by_type=by_type,
            count_by_subtype=by_subtype,
            count_archived=archived,
            count_excluded_from_net_worth=excluded,
            count_with_recent_activity=recent,
        )

    def _load_or_default(self, account_id: str) -> AccountSettings:
        """Load existing settings or construct a default for the given account."""
        return self._load_settings(account_id) or AccountSettings(
            account_id=account_id, account_name=self._names.current_name(account_id)
        )

    def rename(
        self, account_id: str, account_name: str, *, actor: str = "system"
    ) -> AccountSettings:
        """Give the account a new current name.

        Deprecated: prefer ``settings_update(account_name=...)``. Kept as a
        thin delegate for internal callers that haven't migrated; ``actor``
        defaults to ``"system"`` (the programmatic-caller convention from
        ``MatchApplier.add_merchant``) since no surface drives this path.
        """
        settings, _ = self.settings_update(
            account_id, account_name=account_name, actor=actor
        )
        return settings

    def set_include_in_net_worth(
        self, account_id: str, include: bool, *, actor: str = "system"
    ) -> AccountSettings:
        """Toggle include_in_net_worth flag. Idempotent.

        Deprecated: prefer ``settings_update(include_in_net_worth=...)``.
        """
        settings, _ = self.settings_update(
            account_id, include_in_net_worth=include, actor=actor
        )
        return settings

    def archive(self, account_id: str, *, actor: str = "system") -> AccountSettings:
        """Set archived=TRUE and stamp archived_at with today's date.

        include_in_net_worth is untouched -- archiving no longer cascades to
        it. Deprecated: prefer ``settings_update(archived=True)``.
        """
        settings, _ = self.settings_update(account_id, archived=True, actor=actor)
        return settings

    def unarchive(self, account_id: str, *, actor: str = "system") -> AccountSettings:
        """Set archived=FALSE and clear archived_at back to NULL.

        include_in_net_worth is untouched -- it was never changed by
        archiving. Deprecated: prefer ``settings_update(archived=False)``.
        """
        settings, _ = self.settings_update(account_id, archived=False, actor=actor)
        return settings

    def settings_update(
        self,
        account_id: str,
        *,
        actor: str,
        official_name: str | None | object = None,
        last_four: str | None | object = None,
        account_subtype: str | None | object = None,
        account_type: str | None | object = None,
        holder_category: str | None | object = None,
        currency_code: str | None | object = None,
        credit_limit: Decimal | None | object = None,
        account_name: str | None = None,
        default_cost_basis_method: str | None | object = None,
        investment_source_type: str | None | object = None,
        verify_source_choice: Callable[[SourceChoicePreview], None] | None = None,
        include_in_net_worth: bool | None = None,
        archived: bool | None = None,
    ) -> tuple[AccountSettings, list[dict[str, str]]]:
        """Partial update of structural and user-state metadata.

        None means "no change", CLEAR sentinel means "set to NULL" (only valid
        for nullable text fields), any other value writes that value. Returns
        the updated settings and a list of soft-validation warnings (empty if
        all values are canonical).

        ``account_name`` renames the account. The old name keeps finding it, and
        there is no clearing one: an account always has a name. Repeating the
        current name keeps it, which settles an open question about it.

        ``archived`` and ``include_in_net_worth`` are independent fields —
        archiving no longer forces ``include_in_net_worth=False``. Instead,
        ``archived=True`` stamps ``archived_at`` with today's date the first
        time the account transitions to archived (a later call while it is
        already archived leaves the stored date untouched); ``archived=False``
        clears ``archived_at`` back to NULL. ``archived_at`` is what lets a
        stock-measure report (net worth) exclude the account only for dates
        after it, instead of retroactively — see
        docs/specs/reports-net-worth-sql-surface.md §``app.account_settings``.

        ``default_cost_basis_method`` is hard-validated (unlike the soft
        ``account_subtype`` / ``holder_category`` warnings): a non-CLEAR,
        non-None value outside :data:`COST_BASIS_METHODS` raises ``UserError``
        (code ``mutation_invalid_input``) before the DB write. The column's
        ``CHECK`` constraint is the backstop, not the primary contract.

        ``investment_source_type`` is hard-validated against
        :data:`INVESTMENT_SOURCE_TYPES` (lowercase only; ``CLEAR`` uses every
        source again). A real change stamps
        ``investment_source_type_changed_at`` and restates from
        ``core.dim_accounts`` before returning; repeating the current value is a
        no-op for this field. A catalog that predates V069 refuses the field
        (``infra_database_upgrade_required``) while every other setting keeps
        working. See docs/specs/investment-source-choice.md.
        """
        self._assert_account_exists(account_id)
        if account_type is not None and not has_column(
            self._db, ACCOUNT_SETTINGS, "account_type"
        ):
            raise UserError(
                "Account type overrides require a database upgrade.",
                code=error_codes.INFRA_DATABASE_UPGRADE_REQUIRED,
                hint="Run 'moneybin db migrate apply' before setting or clearing account type.",
            )
        current = self._load_or_default(account_id)
        diff: dict[str, object] = {}
        warnings: list[dict[str, str]] = []

        # archived_at is date-scoped, derived history state, not a caller
        # input: stamp it with today's date on the FALSE->TRUE transition
        # (idempotent -- re-archiving an already-archived account leaves the
        # stored date alone), and clear it back to NULL on unarchive.
        # include_in_net_worth is untouched either way (no cascade). Either
        # transition also stamps archived_changed_at: it moves is_categorizable
        # on every core.fct_transactions row of the account.
        if archived is True and not current.archived:
            diff["archived_at"] = ProfileSettingsService(self._db).today()
        elif archived is False and current.archived:
            diff["archived_at"] = None
        if "archived_at" in diff:
            diff["archived_changed_at"] = self._db.execute(
                "SELECT NOW()::TIMESTAMPTZ"
            ).fetchone()[0]  # type: ignore[index]  # NOW() always returns a row

        def _resolve(field_name: str, new: object) -> None:
            if new is None:
                return
            if new is CLEAR:
                diff[field_name] = None
                return
            diff[field_name] = new

        _resolve("official_name", official_name)
        _resolve("last_four", last_four)
        _resolve("account_subtype", account_subtype)
        _resolve("account_type", account_type)
        _resolve("holder_category", holder_category)
        _resolve("currency_code", currency_code)
        _resolve("credit_limit", credit_limit)
        _resolve("default_cost_basis_method", default_cost_basis_method)
        _resolve("investment_source_type", investment_source_type)
        # Non-null booleans: pass-through when set, no CLEAR semantics.
        if include_in_net_worth is not None:
            diff["include_in_net_worth"] = include_in_net_worth
        if archived is not None:
            diff["archived"] = archived

        # The canonical-spelling checks below have to judge the value that will
        # be written, not the one that arrived: `AccountSettings` trims on
        # construction, so checking the raw diff warned that "  checking  " is
        # not a Plaid subtype while storing the canonical "checking" it had
        # just doubted -- and handed `suggest_subtype` a padded string to
        # match, which is where the suggestion that makes the warning
        # actionable comes from.
        for field_name in _TRIMMED_SETTING_FIELDS:
            pending = diff.get(field_name)
            if isinstance(pending, str):
                diff[field_name] = normalize_setting_text(pending)

        pending_type = diff.get("account_type")
        if pending_type is not None:
            normalized_type = (
                pending_type.strip().lower() if isinstance(pending_type, str) else None
            )
            if normalized_type not in canonical_account_types():
                valid = ", ".join(sorted(canonical_account_types()))
                raise UserError(
                    f"Invalid account type. Valid types: {valid}.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                    hint="Set a canonical type; subtype is a separate setting.",
                )
            diff["account_type"] = normalized_type

        subtype = diff.get("account_subtype")
        if isinstance(subtype, str) and not is_canonical_subtype(subtype):
            warnings.append({
                "field": "account_subtype",
                "message": f"'{subtype}' is not a known Plaid subtype",
                "suggestion": suggest_subtype(subtype) or "",
            })
        holder = diff.get("holder_category")
        if isinstance(holder, str) and not is_canonical_holder_category(holder):
            warnings.append({
                "field": "holder_category",
                "message": f"'{holder}' is not a known holder category",
                "suggestion": suggest_holder_category(holder) or "",
            })

        # Hard validation (not a soft warning): default_cost_basis_method is a
        # closed vocabulary. Raise before the DB write; the CHECK constraint
        # is the backstop, not the primary contract.
        method = diff.get("default_cost_basis_method")
        if isinstance(method, str) and method not in COST_BASIS_METHODS:
            valid = ", ".join(sorted(COST_BASIS_METHODS))
            raise UserError(
                f"Invalid cost-basis method: {method!r}. Valid methods: {valid}.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint=f"Valid methods: {valid}.",
            )

        # Same hard validation for the investment source, plus a guard for a
        # catalog that predates V069: the repo would silently drop the value
        # there, and a source choice that is not persisted must not look saved.
        if "investment_source_type" in diff:
            if not has_column(self._db, ACCOUNT_SETTINGS, "investment_source_type"):
                raise UserError(
                    "This database predates the investment source setting.",
                    code=error_codes.INFRA_DATABASE_UPGRADE_REQUIRED,
                    hint="Run 'moneybin db migrate apply' and try again.",
                )
            source = diff["investment_source_type"]
            if source is not None and source not in INVESTMENT_SOURCE_TYPES:
                valid = ", ".join(sorted(INVESTMENT_SOURCE_TYPES))
                raise UserError(
                    f"Invalid investment source type: {source!r}. Valid: {valid}.",
                    code=error_codes.MUTATION_INVALID_INPUT,
                    hint=f"Valid investment source types: {valid}.",
                )
            if source == current.investment_source_type:
                del diff["investment_source_type"]
            else:
                diff["investment_source_type_changed_at"] = self._db.execute(
                    "SELECT NOW()::TIMESTAMPTZ"
                ).fetchone()[0]  # type: ignore[index]  # NOW() always returns a row

        # The materialized ledgers fold these change times instead of the row's
        # updated_at, which any setting advances. Repeating the current value
        # is a no-op for the field, so it neither stamps nor restates.
        for field_name, stamp in _LEDGER_CHANGE_STAMPS:
            if field_name not in diff:
                continue
            if diff[field_name] == getattr(current, field_name):
                del diff[field_name]
            else:
                # NOW() always returns one non-null aware instant.
                diff[stamp] = cast(
                    tuple[datetime],
                    self._db.execute("SELECT NOW()::TIMESTAMPTZ").fetchone(),
                )[0]

        # Refused before the transaction, so a bad name leaves every other field
        # as it was.
        if account_name is not None:
            account_name = self._names.validate(account_name, account_id=account_id)
        naming = account_name is not None and (
            account_name != current.account_name
            or self._name_reviews.status(account_id) == "pending"
        )

        # No fields to change → no write. Under Invariant 10 a repo call would
        # bump updated_at and emit an `account_settings.set` audit row for a
        # mutation that changed nothing — misleading forensic evidence. Return
        # the current state untouched (warnings are empty when diff is empty).
        if not diff and not naming:
            return current, warnings

        target = dataclasses.replace(current, **cast(dict[str, Any], diff))
        self._db.begin()
        try:
            if "investment_source_type" in diff:
                from moneybin.services.investment_membership_service import (
                    InvestmentMembershipService,
                )

                preview = InvestmentMembershipService(self._db).preview_source_choice(
                    account_id, target.investment_source_type
                )
                if preview.changes:
                    if verify_source_choice is None:
                        raise UserError(
                            "Investment source changes require preview confirmation.",
                            code=error_codes.MUTATION_CONFIRMATION_REQUIRED,
                            hint="Use accounts set to review and confirm the impact.",
                        )
                if verify_source_choice is not None:
                    verify_source_choice(preview)
            if diff:
                self._settings_repo.set(
                    account_id=target.account_id,
                    official_name=target.official_name,
                    last_four=target.last_four,
                    account_subtype=target.account_subtype,
                    account_type=target.account_type,
                    holder_category=target.holder_category,
                    currency_code=target.currency_code,
                    credit_limit=target.credit_limit,
                    archived=target.archived,
                    archived_at=target.archived_at,
                    include_in_net_worth=target.include_in_net_worth,
                    default_cost_basis_method=target.default_cost_basis_method,
                    investment_source_type=target.investment_source_type,
                    investment_source_type_changed_at=target.investment_source_type_changed_at,
                    archived_changed_at=target.archived_changed_at,
                    account_type_changed_at=target.account_type_changed_at,
                    account_subtype_changed_at=target.account_subtype_changed_at,
                    currency_code_changed_at=target.currency_code_changed_at,
                    default_cost_basis_method_changed_at=(
                        target.default_cost_basis_method_changed_at
                    ),
                    in_outer_txn=True,
                    actor=actor,
                    context=(
                        {INCLUDE_DECISION_MARKER: True}
                        if include_in_net_worth is not None
                        else None
                    ),
                )
            if naming and account_name is not None:
                self._names.rename(
                    account_id, account_name, actor=actor, in_outer_txn=True
                )
                self._name_reviews.close(
                    account_id,
                    status="kept"
                    if account_name == current.account_name
                    else "renamed",
                    actor=actor,
                    in_outer_txn=True,
                )
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise
        # No account id: a legacy one can be the bank's own account number.
        fields = sorted([*diff, *(["account_name"] if naming else [])])
        logger.info(f"Updated account settings: fields={fields}")
        if naming:
            self._name_reviews.refresh_pending_gauge()
        # A display-only edit (a last four) is read by the
        # core.dim_accounts view alone and needs no rebuild.
        if restating_columns(ACCOUNT_SETTINGS, diff):
            from moneybin.services.restate import restate_after_write

            restate_after_write(
                self._db, [ACCOUNT_SETTINGS], committed_change="setting"
            )
        # Re-read rather than return `target`: on a pre-V063 catalog opened
        # with no_auto_upgrade=True, AccountSettingsRepo.set() silently drops
        # archived_at from the write (its own docstring says so), so `target`
        # -- built before the write ran -- would claim a date the row never
        # received. `_load_or_default` is the same catalog-guarded read
        # `_load_settings` uses elsewhere, so the value this method returns
        # always matches what the repo actually persisted, never what the
        # write path silently dropped.
        return self._load_or_default(account_id), warnings

    def resolve(self, query: str, limit: int | None = 5) -> AccountResolvePayload:
        """Find accounts by a free-text name or by an account number.

        A query holding four or more digits is tried as an account number first
        (see :meth:`_match_number`); one made only of digits is never compared
        with names. Otherwise scores each account against account_name,
        account_subtype, and institution_name using difflib.SequenceMatcher.
        Returns the top-`limit` matches sorted by confidence descending, then
        stable account ID.
        ``limit=None`` returns every match; ``limit < 1`` returns an empty payload.

        See docs/specs/moneybin-mcp.md §accounts_resolve.
        """
        query_clean = query.lower().strip()
        if not query_clean or (limit is not None and limit < 1):
            return AccountResolvePayload(matches=[])

        rows = self._db.execute(
            f"""
            SELECT account_id, account_name, account_subtype, institution_name
            FROM {DIM_ACCOUNTS.full_name}
            """
        ).fetchall()

        by_number = self._match_number(query_clean)
        if by_number is not None:
            matched_on, account_ids = by_number
            found = [
                AccountResolutionItem(
                    account_id=account_id,
                    account_name=account_name,
                    account_subtype=account_subtype,
                    institution_name=institution_name,
                    confidence=1.0
                    if matched_on == "account_number"
                    else _LAST_FOUR_CONFIDENCE,
                    handle=account_handle(account_name)
                    if is_a_name(account_name)
                    else None,
                    matched_on=matched_on,
                )
                for account_id, account_name, account_subtype, institution_name in sorted(
                    rows
                )
                if account_id in account_ids
            ]
            logger.info(f"Resolved number query: {len(found)} accounts")
            return AccountResolvePayload(
                matches=found if limit is None else found[:limit]
            )

        scored: list[AccountResolutionItem] = []
        for account_id, account_name, account_subtype, institution_name in rows:
            best = 0.0
            # The sentinel is the one label every unnameable account shares, so
            # scoring it reports a perfect match between accounts that have
            # nothing in common. Only account_name is filtered: a subtype or
            # institution is a real attribute even when the name is absent.
            scorable = (
                account_name if is_a_name(account_name) else None,
                account_subtype,
                institution_name,
            )
            for field_value in scorable:
                if field_value:
                    ratio = SequenceMatcher(
                        None, query_clean, field_value.lower()
                    ).ratio()
                    if ratio > best:
                        best = ratio
            if best > 0:
                scored.append(
                    AccountResolutionItem(
                        account_id=account_id,
                        account_name=account_name,
                        account_subtype=account_subtype,
                        institution_name=institution_name,
                        confidence=best,
                        handle=account_handle(account_name)
                        if is_a_name(account_name)
                        else None,
                    )
                )

        scored.sort(key=lambda row: (-row.confidence, row.account_id))
        top = scored if limit is None else scored[:limit]
        logger.info(
            f"Resolved query (len={len(query_clean)}): "
            f"{len(scored)} candidates, returning {len(top)}"
        )
        return AccountResolvePayload(matches=top)

    def _match_number(
        self, query: str
    ) -> tuple[Literal["account_number", "last_four"], set[str]] | None:
        """Accounts a number query names, or None when it isn't one.

        A complete number matches exactly, ignoring punctuation and leading
        zeros. Failing that, accounts whose last four agree are possible
        matches, but only those with no complete number on file: one that has
        a different number is not the account.
        """
        wanted = normalize_account_identifier(query)
        if sum(character.isdigit() for character in wanted) < 4:
            return None
        last_four = _LAST_FOUR_QUERY.fullmatch(query)

        numbers: dict[str, set[str]] = {}
        complete: set[str] = set()
        if last_four is None:
            significant = wanted.lstrip("0")
            for account_id, value, is_a_number in self._db.execute(
                f"""
                SELECT account_id, ref_value, ref_kind = 'full_number'
                FROM {ACCOUNT_LINKS.full_name}
                WHERE status = 'accepted'
                  AND ref_kind IN ('source_native', 'full_number')
                UNION
                SELECT links.account_id, a.account_number, TRUE
                FROM {TABULAR_ACCOUNTS.full_name} AS a
                JOIN {ACCOUNT_LINKS.full_name} AS links
                  ON links.status = 'accepted'
                  AND links.ref_kind = 'source_native'
                  AND links.source_type = a.source_type
                  AND links.source_origin = a.source_origin
                  AND links.ref_value = a.account_id
                WHERE a.account_number IS NOT NULL
                """  # TableRef constants only
            ).fetchall():
                # A scoped reference is "<routing or institution>:<number>".
                number = normalize_account_identifier(value.rpartition(":")[2])
                numbers.setdefault(account_id, set()).add(number.lstrip("0"))
                # A source's own reference may be an opaque id, so only one made
                # of digits counts as a number. Leading X's are a mask.
                if (is_a_number or number.isdigit()) and len(number.lstrip("X")) > 4:
                    complete.add(account_id)
            exact = {
                account_id
                for account_id, held in numbers.items()
                if significant and significant in held
            }
            if exact:
                return "account_number", exact
            if not wanted.isdigit():
                return None

        tail = last_four.group(1) if last_four else wanted[-4:]
        rows = self._db.execute(
            f"SELECT account_id FROM {DIM_ACCOUNTS.full_name} WHERE last_four = ?",  # TableRef constant
            [tail],
        ).fetchall()
        return "last_four", {row[0] for row in rows} - complete

    def resolve_account(self, reference: str, *, allow_archived: bool = True) -> str:
        """The ``account_id`` a person or an agent means by ``reference``.

        An exact ``account_id`` wins; otherwise the reference's handle is looked
        up among every current and former account name. A handle belongs to one
        account and never looks like an id, so this matches one account or
        raises ``AccountNotFoundError``. ``allow_archived=False`` refuses an
        archived account by saying so.

        Distinct from :meth:`resolve`, the ranked fuzzy search.
        """
        from moneybin.services.account_resolver import AccountResolver

        outcome = "missing"
        account_id: str | None = None
        if AccountResolver(self._db).knows_account_id(reference):
            account_id, outcome = reference, "id"
        elif found := self._names.find(account_handle(reference)):
            account_id = found.account_id
            outcome = "current_name" if found.is_current else "former_name"
        ACCOUNT_REFERENCES_TOTAL.labels(
            outcome=outcome, surface=current_surface()
        ).inc()
        if account_id is None:
            raise AccountNotFoundError(
                reference, self._names.current_handles(limit=_LISTED_HANDLES_CAP + 1)
            )
        if not allow_archived and self._is_archived(account_id):
            raise UserError(
                "That account is archived.",
                code=error_codes.ACCOUNT_ARCHIVED,
                hint="Unarchive it first with "
                "'moneybin accounts set <account> --unarchive'.",
            )
        return account_id

    def check_rename(self, account_id: str, name: str) -> str:
        """Return a new name for this account, trimmed, or refuse it."""
        return self._names.validate(name, account_id=account_id)

    def check_new_account_name(self, name: str, *, siblings: Iterable[str] = ()) -> str:
        """Return a name for an account that does not exist yet, trimmed.

        Refuses one that already means an account, so a caller never makes a
        second account by naming the first as new. ``siblings`` are the names
        already given to other accounts in the same file.
        """
        from moneybin.repositories.account_names_repo import check_account_name
        from moneybin.services.account_resolver import AccountResolver

        name = check_account_name(name)
        if account_handle(name) in {account_handle(sibling) for sibling in siblings}:
            raise UserError(
                "Another account in this file was given that name.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint="Give each account its own name.",
            )
        if AccountResolver(self._db).knows_account_id(name) or self._names.find(
            account_handle(name)
        ):
            raise UserError(
                "That name is already an account, so it cannot name a new one.",
                code=error_codes.MUTATION_INVALID_INPUT,
                hint=f"Pass {name!r} as the account instead: --account on the command "
                "line, account in a tool call.",
            )
        return name

    def _is_archived(self, account_id: str) -> bool:
        # The setting itself: core may not be built yet.
        settings = self._load_settings(account_id)
        return settings is not None and settings.archived
