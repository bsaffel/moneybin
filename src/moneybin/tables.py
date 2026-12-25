"""Table registry — single source of truth for schema-qualified table names.

All consumers (MCP server, CLI, services) import table constants from here.
"""

from __future__ import annotations

import sys
from typing import Literal, NamedTuple

# When adding a new TableRef constant: if it should be visible to MCP
# clients via the curated `moneybin://schema` resource, pass
# audience="interface". Otherwise it stays internal (default).


class TableRef(NamedTuple):
    """Reference to a database table with schema and name."""

    schema: str
    name: str
    audience: Literal["interface", "internal"] = "internal"

    @property
    def full_name(self) -> str:
        """Schema-qualified table name for use in SQL queries."""
        return f"{self.schema}.{self.name}"


SIMPLEFIN_ACCOUNTS = TableRef("raw", "simplefin_accounts")
SIMPLEFIN_TRANSACTIONS = TableRef("raw", "simplefin_transactions")
SIMPLEFIN_BALANCES = TableRef("raw", "simplefin_balances")
SIMPLEFIN_RESPONSES = TableRef("raw", "simplefin_responses")
SIMPLEFIN_SYNC_RECEIPTS = TableRef("raw", "simplefin_sync_receipts")


# -- Core layer (canonical tables built by SQLMesh transforms) --
DIM_ACCOUNTS = TableRef("core", "dim_accounts", audience="interface")
FCT_TRANSACTIONS = TableRef("core", "fct_transactions", audience="interface")
FCT_TRANSACTION_LINES = TableRef("core", "fct_transaction_lines", audience="interface")
BRIDGE_TRANSFERS = TableRef("core", "bridge_transfers", audience="interface")
# Gold transaction -> the source system's merchant-entity reference. Promoted
# out of prep so categorization and merchant resolution bind to a licensed
# core surface instead of the shape-unstable merge layer.
BRIDGE_MERCHANT_ENTITIES = TableRef(
    "core", "bridge_merchant_entities", audience="interface"
)
FCT_BALANCES = TableRef("core", "fct_balances", audience="interface")
FCT_BALANCES_DAILY = TableRef("core", "fct_balances_daily", audience="interface")

# -- Raw tables (used until core models are built for these entities) --
OFX_ACCOUNTS = TableRef("raw", "ofx_accounts")
OFX_TRANSACTIONS = TableRef("raw", "ofx_transactions")
OFX_BALANCES = TableRef("raw", "ofx_balances")
PLAID_ACCOUNTS = TableRef("raw", "plaid_accounts")
PLAID_TRANSACTIONS = TableRef("raw", "plaid_transactions")
PLAID_BALANCES = TableRef("raw", "plaid_balances")

# -- Raw tabular tables (replaces csv_* tables) --
TABULAR_TRANSACTIONS = TableRef("raw", "tabular_transactions")
TABULAR_ACCOUNTS = TableRef("raw", "tabular_accounts")
MANUAL_TRANSACTIONS = TableRef("raw", "manual_transactions")
GSHEET_SEEDS = TableRef("raw", "gsheet_seeds")
PDF_SEEDS = TableRef("raw", "pdf_seeds")

# -- App tables (application-managed data) --
PDF_FORMATS = TableRef("app", "pdf_formats")
ACCOUNT_SETTINGS = TableRef("app", "account_settings", audience="interface")
UTC_UPGRADE_PROVENANCE = TableRef("app", "utc_upgrade_provenance")
PROFILE_SETTINGS = TableRef("app", "profile_settings", audience="interface")
BALANCE_ASSERTIONS = TableRef("app", "balance_assertions", audience="interface")
TRANSACTION_CATEGORIES = TableRef("app", "transaction_categories", audience="interface")
CATEGORIZATION_DECISIONS = TableRef("app", "categorization_decisions")
BUDGETS = TableRef("app", "budgets", audience="interface")
TRANSACTION_NOTES = TableRef("app", "transaction_notes", audience="interface")
TRANSACTION_TAGS = TableRef("app", "transaction_tags", audience="interface")
TRANSACTION_SPLITS = TableRef("app", "transaction_splits", audience="interface")
IMPORT_LOG = TableRef("app", "import_log")
SYNC_JOB_STATE = TableRef("app", "sync_job_state")
IMPORTS = TableRef("app", "imports", audience="interface")
IMPORT_PREVIEWS = TableRef("app", "import_previews")
IMPORT_PREVIEW_SNAPSHOTS = TableRef("raw", "import_preview_snapshots")
AUDIT_LOG = TableRef("app", "audit_log", audience="interface")
CATEGORIES = TableRef("core", "dim_categories", audience="interface")
USER_CATEGORIES = TableRef("app", "user_categories")
CATEGORY_OVERRIDES = TableRef("app", "category_overrides")
CATEGORY_SOURCE_MAP = TableRef("app", "category_source_map")
BRIDGE_CATEGORY_SOURCE_MAP = TableRef(
    "core", "bridge_category_source_map", audience="interface"
)
MERCHANTS = TableRef("core", "dim_merchants", audience="interface")
USER_MERCHANTS = TableRef("app", "user_merchants")
CATEGORIZATION_RULES = TableRef("app", "categorization_rules", audience="interface")
PROPOSED_RULES = TableRef("app", "proposed_rules")
# Internal like PROPOSED_RULES: the queue is reached through `reviews`, not SQL.
RULE_CONFLICTS = TableRef("app", "rule_conflicts")
SCHEMA_MIGRATIONS = TableRef("app", "schema_migrations")
VERSIONS = TableRef("app", "versions")
GSHEET_CONNECTIONS = TableRef("app", "gsheet_connections")
EXPORT_DESTINATIONS = TableRef("app", "export_destinations")
AI_CONSENT_GRANTS = TableRef("app", "ai_consent_grants")
USER_REPORTS = TableRef("app", "user_reports", audience="interface")
METRICS = TableRef("app", "metrics")

# -- App tabular tables --
TABULAR_FORMATS = TableRef("app", "tabular_formats")

# -- App matching tables --
MATCH_DECISIONS = TableRef("app", "match_decisions")
INVESTMENT_MATCH_DECISIONS = TableRef("app", "investment_match_decisions")
INVESTMENT_EVENT_MEMBERS = TableRef("app", "investment_event_members")
INVESTMENT_MATCH_FIELD_RESOLUTIONS = TableRef(
    "app", "investment_match_field_resolutions"
)
PLAID_INVESTMENT_REVISIONS = TableRef("prep", "stg_plaid__investment_revisions")
INVESTMENT_EVENT_HEADERS = TableRef("prep", "int_investment_events__headers")
INVESTMENT_EVENT_LEGS = TableRef("prep", "int_investment_events__legs")
INVESTMENT_EVENT_EVIDENCE = TableRef("prep", "int_investment_events__evidence")
INVESTMENT_SOURCE_PROJECTION = TableRef(
    "prep", "int_investment_events__source_projection"
)
INVESTMENT_OPENING_PROJECTION = TableRef(
    "prep", "int_investment_events__opening_projection"
)
ALIAS_INVESTMENT_EVENT_IDS = TableRef("core", "alias_investment_event_ids")
ALIAS_INVESTMENT_TRANSACTION_IDS = TableRef("core", "alias_investment_transaction_ids")
SEED_SOURCE_PRIORITY = TableRef("app", "seed_source_priority")

# -- App account-identity tables (M1S) --
ACCOUNT_LINKS = TableRef("app", "account_links")
ACCOUNT_LINK_DECISIONS = TableRef("app", "account_link_decisions")
ACCOUNT_NAMES = TableRef("app", "account_names")
ACCOUNT_NAME_REVIEWS = TableRef("app", "account_name_reviews")
TRANSACTION_ID_ALIASES = TableRef("app", "transaction_id_aliases")

# -- App merchant-identity tables (M1T) --
MERCHANT_LINKS = TableRef("app", "merchant_links")
MERCHANT_LINK_DECISIONS = TableRef("app", "merchant_link_decisions")

# -- Investments tables (M1J) --
# The five core models are audience="interface": their SQLMesh models +
# schema-catalog examples have landed (INTERFACE_TABLES is a live contract:
# the table must exist in the catalog DB and carry query examples).
SECURITIES = TableRef("app", "securities")
LOT_SELECTIONS = TableRef("app", "lot_selections")
MANUAL_INVESTMENT_TRANSACTIONS = TableRef("raw", "manual_investment_transactions")
PLAID_SECURITIES = TableRef("raw", "plaid_securities")
PLAID_INVESTMENT_TRANSACTIONS = TableRef("raw", "plaid_investment_transactions")
PLAID_INVESTMENT_TRANSACTION_RECEIPTS = TableRef(
    "raw", "plaid_investment_transaction_receipts"
)
PLAID_INVESTMENT_HOLDINGS = TableRef("raw", "plaid_investment_holdings")
PLAID_INVESTMENT_HOLDING_LOTS = TableRef("raw", "plaid_investment_holding_lots")
PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS = TableRef(
    "raw", "plaid_investment_holdings_snapshots"
)
SECURITY_LINKS = TableRef("app", "security_links")
SECURITY_LINK_DECISIONS = TableRef("app", "security_link_decisions")
DIM_SECURITIES = TableRef("core", "dim_securities", audience="interface")
FCT_INVESTMENT_TRANSACTIONS = TableRef(
    "core", "fct_investment_transactions", audience="interface"
)
FCT_INVESTMENT_LOTS = TableRef("core", "fct_investment_lots", audience="interface")
FCT_REALIZED_GAINS = TableRef("core", "fct_realized_gains", audience="interface")
DIM_HOLDINGS = TableRef("core", "dim_holdings", audience="interface")
DIM_HOLDINGS_BROKER_REPORTED = TableRef(
    "core", "dim_holdings_broker_reported", audience="interface"
)
DIM_HOLDINGS_BROKER_POSITIONS = TableRef(
    "core", "dim_holdings_broker_positions", audience="interface"
)
SECURITY_PRICES = TableRef("raw", "security_prices")
SECURITY_PRICE_OVERRIDES = TableRef("app", "security_price_overrides")
FCT_SECURITY_PRICES = TableRef("core", "fct_security_prices", audience="interface")

# -- Multi-currency (M1K) --
# Internal audience: the cache is read through CurrencyService, never queried
# directly, so it carries no schema-catalog examples.
EXCHANGE_RATES = TableRef("raw", "exchange_rates")
EXCHANGE_RATE_CURRENCIES = TableRef("raw", "exchange_rate_currencies")
EXCHANGE_RATE_COVERAGE = TableRef("raw", "exchange_rate_coverage")
EXCHANGE_RATE_OVERRIDES = TableRef("app", "exchange_rate_overrides")
BRIDGE_CURRENCY_CONVERSIONS = TableRef("core", "bridge_currency_conversions")
FCT_CURRENCY_LOTS = TableRef("core", "fct_currency_lots")
FCT_REALIZED_FX_GAINS = TableRef("core", "fct_realized_fx_gains")
# The rate spine (reports-net-worth-sql-surface.md §Rate models). Internal for
# now, same as the three tables above: nothing in reports.* joins it yet (that
# lands with the report rungs this spec's spine feeds), so there is no
# schema-catalog example query to write. Promote to audience="interface"
# alongside that work.
STG_EXCHANGE_RATES = TableRef("prep", "stg_exchange_rates")
FCT_EXCHANGE_RATES = TableRef("core", "fct_exchange_rates")
FCT_EXCHANGE_RATES_DAILY = TableRef("core", "fct_exchange_rates_daily")
FCT_EXCHANGE_RATES_EFFECTIVE = TableRef("core", "fct_exchange_rates_effective")

# -- Seed tables (materialized by SQLMesh from CSV) --
SEED_CATEGORIES = TableRef("seeds", "categories")
SEED_CATEGORY_SOURCE_MAP = TableRef("seeds", "category_source_map")
SEED_EXCHANGE_MIC_MAP = TableRef("seeds", "exchange_mic_map")
SEED_ACCOUNT_TYPE_MAP = TableRef("seeds", "account_type_map")
SEED_INSTITUTIONS = TableRef("seeds", "institutions")
SEED_PRICE_SOURCE_MAP = TableRef("seeds", "price_source_map")

# -- Prep / staging models (built by SQLMesh transforms) --
INT_TRANSACTIONS_UNIONED = TableRef("prep", "int_transactions__unioned")
INT_TRANSACTIONS_MATCHED = TableRef("prep", "int_transactions__matched")
INT_TRANSACTIONS_MERGED = TableRef("prep", "int_transactions__merged")
INT_ACCOUNTS_MERGED = TableRef("prep", "int_accounts__merged")
INT_ACCOUNTS_SURVIVORS = TableRef("prep", "int_accounts__survivors")
INT_BALANCE_ASSERTIONS_MERGED = TableRef("prep", "int_balance_assertions__merged")
STG_OFX_ACCOUNTS = TableRef("prep", "stg_ofx__accounts")
STG_PLAID_ACCOUNTS = TableRef("prep", "stg_plaid__accounts")
STG_PLAID_TRANSACTIONS = TableRef("prep", "stg_plaid__transactions")
STG_SIMPLEFIN_TRANSACTIONS = TableRef("prep", "stg_simplefin__transactions")
STG_SECURITY_PRICES = TableRef("prep", "stg_security_prices")
STG_TABULAR_ACCOUNTS = TableRef("prep", "stg_tabular__accounts")

# Diagnostic-only staging views read by DoctorService (Layer Rule 2 in
# architecture-shared-primitives.md licenses the prep.* read, not the literal
# string — these bring the same four remaining doctor call sites in line with
# the STG_SECURITY_PRICES / INT_TRANSACTIONS_* constants already used beside
# them).
STG_PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS = TableRef(
    "prep", "stg_plaid__investment_holdings_snapshots"
)
STG_PLAID_INVESTMENT_TRANSACTIONS = TableRef(
    "prep", "stg_plaid__investment_transactions"
)
STG_PLAID_INVESTMENT_HOLDINGS = TableRef("prep", "stg_plaid__investment_holdings")
INT_MANUAL_INVESTMENT_IDENTITY = TableRef("prep", "int_manual__investment_identity")
STG_PLAID_OPENING_LOT_REVIEW = TableRef("prep", "stg_plaid__opening_lot_review")

# -- Meta schema (cross-source provenance + lineage) --
FCT_TRANSACTION_PROVENANCE = TableRef("meta", "fct_transaction_provenance")
MODEL_FRESHNESS = TableRef("meta", "model_freshness")

# -- Synthetic tables (created on demand by the generator) --
GROUND_TRUTH = TableRef("synthetic", "ground_truth")

# -- Reports presentation views (SQLMesh-managed, read-only) --
# One model per CLI/MCP `reports *` surface. Consumers read; never write.
REPORTS_NET_WORTH = TableRef("reports", "net_worth", audience="interface")
REPORTS_CASH_FLOW = TableRef("reports", "cash_flow", audience="interface")
REPORTS_SPENDING_TREND = TableRef("reports", "spending_trend", audience="interface")
REPORTS_RECURRING_SUBSCRIPTIONS = TableRef(
    "reports", "recurring_subscriptions", audience="interface"
)
REPORTS_MERCHANT_ACTIVITY = TableRef(
    "reports", "merchant_activity", audience="interface"
)
REPORTS_LARGE_TRANSACTIONS = TableRef(
    "reports", "large_transactions", audience="interface"
)
REPORTS_BALANCE_DRIFT = TableRef("reports", "balance_drift", audience="interface")
REPORTS_REALIZED_FX = TableRef("reports", "realized_fx", audience="interface")
REPORTS_NET_WORTH_ACCOUNTS = TableRef(
    "reports", "net_worth_accounts", audience="interface"
)
REPORTS_NET_WORTH_CURRENCIES = TableRef(
    "reports", "net_worth_currencies", audience="interface"
)


def _all_table_refs() -> tuple[TableRef, ...]:
    """Collect every TableRef constant defined at module scope.

    Walks this module's globals so the interface set is derived from
    the constant declarations rather than maintained as a parallel list.
    """
    module = sys.modules[__name__]
    return tuple(
        value for value in vars(module).values() if isinstance(value, TableRef)
    )


INTERFACE_TABLES: tuple[TableRef, ...] = tuple(
    t for t in _all_table_refs() if t.audience == "interface"
)
