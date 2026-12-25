"""Metric definitions for MoneyBin.

All metrics use the ``moneybin_`` prefix. Each metric is a module-level
constant bound to the default prometheus_client registry.

Adding a new metric: define it here, then record it manually at the call
site that matters (e.g. ``CATEGORIZATION_AUTO_RATE.set(0.78)``).
"""

from collections.abc import Iterable

from prometheus_client import Counter, Gauge, Histogram

# ── Import pipeline ──────────────────────────────────────────────────────────

IMPORT_RECORDS_TOTAL = Counter(
    "moneybin_import_records_total",
    "Total records imported across all sources",
    ["source_type"],
)

IMPORT_DURATION_SECONDS = Histogram(
    "moneybin_import_duration_seconds",
    "Duration of import operations in seconds",
    ["source_type"],
)

IMPORT_ERRORS_TOTAL = Counter(
    "moneybin_import_errors_total",
    "Total import errors by source and error type",
    ["source_type", "error_type"],
)

INBOX_SYNC_TOTAL = Counter(
    "moneybin_inbox_sync_total",
    "Inbox file outcomes per sync",
    ["outcome"],
)

INBOX_SYNC_DURATION_SECONDS = Histogram(
    "moneybin_inbox_sync_duration_seconds",
    "Duration of one inbox drain (seconds)",
)

IMPORT_BATCH_SIZE = Histogram(
    "moneybin_import_batch_size",
    "Files per ImportService.import_files() call",
    buckets=(1, 2, 5, 10, 20, 50, 100, 500),
)

# ── Tabular import ───────────────────────────────────────────────────────────

TABULAR_FORMAT_MATCHES = Counter(
    "moneybin_tabular_format_matches_total",
    "Tabular format matches by format name and source",
    ["format_name", "format_source"],
)

TABULAR_DETECTION_CONFIDENCE = Counter(
    "moneybin_tabular_detection_confidence_total",
    "Column mapping detection confidence distribution",
    ["confidence"],
)

TABULAR_IMPORT_BATCHES = Counter(
    "moneybin_tabular_import_batches_total",
    "Import batch lifecycle events",
    ["status"],
)

OFX_IMPORT_BATCHES = Counter(
    "moneybin_ofx_import_batches_total",
    "OFX/QFX/QBO import batches by status (complete, partial, failed).",
    labelnames=("status",),
)

# No label: counts raw transaction rows whose non-unique FITID was rewritten
# with a content-hash suffix so a shared-FITID pair isn't collapsed to one row.
# A non-zero rate flags an institution that violates OFX's per-account FITID
# uniqueness promise (queryable in aggregate, not just log-greppable).
OFX_FITID_COLLISION_REPAIRED_TOTAL = Counter(
    "moneybin_ofx_fitid_collision_repaired_total",
    "OFX transaction rows disambiguated after sharing a non-unique FITID.",
)

# Outcomes: "transactions" (routed deterministic), "seed" (not a statement; its
# tables were stored), "failed" (extraction error, or not a statement and no
# tables), "unsupported" (scanned / image-only PDF with no text layer — needs a
# vision-capable backend, Req 5), "needs_extraction" (a statement MoneyBin could
# not read, on any surface; smart-import-recovery Req 2).
PDF_IMPORT_TOTAL = Counter(
    "moneybin_pdf_import_total",
    "PDF imports by outcome and rung.",
    ["outcome", "rung"],
)

PDF_EXTRACTION_CONFIDENCE = Histogram(
    "moneybin_pdf_extraction_confidence",
    "Confidence score from PDF recipe execution (0.0–1.0).",
    buckets=(0.1, 0.3, 0.5, 0.7, 0.85, 0.95, 1.0),
)

# Label values bounded to two: replay_success and replay_failed.
# Keeping cardinality low ensures dashboards + alerts stay stable as user recipe
# counts grow.
PDF_RECIPE_HIT_TOTAL = Counter(
    "moneybin_pdf_recipe_hit_total",
    "PDF imports where a saved format matched the layout fingerprint.",
    ["outcome"],  # values: "replay_success", "replay_failed"
)

# Separate counter (no label) so a Prometheus alert can fire on raw replay
# failures without depending on label cardinality or label filtering.
PDF_REPLAY_GUARD_FAILURE_TOTAL = Counter(
    "moneybin_pdf_replay_guard_failure_total",
    "Saved PDF format matched but reconciliation failed (recipe drift signal).",
)

# What happened AFTER a replay-guard failure. Without this, a fleet where every
# failure self-heals is indistinguishable from one where every failure seeds —
# PDF_REPLAY_GUARD_FAILURE_TOTAL fires before the repair is attempted, so it
# counts the trigger, not the outcome. Cardinality is fixed at 6 by the literal
# label set below.
PDF_SELF_HEAL_TOTAL = Counter(
    "moneybin_pdf_self_heal_total",
    "Outcome of re-deriving a saved PDF recipe found stale — either because it "
    "stopped reconciling or because it read a digit-free account id.",
    ["outcome"],  # repaired | repaired_pending_sign | refused_not_detected
    # | underivable | still_unreconciled | no_identity_gain
)

# Phase 1: cardinality bounded by distinct PDF aliases per user (~dozens).
# Revisit before multi-user hosted launch (M3E).
PDF_SEED_ROWS_TOTAL = Counter(
    "moneybin_pdf_seed_rows_total",
    "Rows written to raw.pdf_seeds.",
    ["alias"],
)

# Phase 2b — bridge egress events. Outcomes: "released" (consented, redacted
# content left in a response), "applied" (agent returned a vetted recipe + rows
# that landed), "declined" (agent or user rejected the proposal), "invalid"
# (response failed parse_bridge_response / Recipe.model_validate). A content-free
# ai_assistance_required result counts nothing here. Labels stay bounded.
PDF_BRIDGE_EGRESS_TOTAL = Counter(
    "moneybin_pdf_bridge_egress_total",
    # Unit is tool invocations, NOT unique documents: "released" bumps once per
    # consented call, so one document previewed then imported emits two
    # "released" increments. Do not normalize as a per-document count.
    "PDF bridge hand-offs (per escalating tool call) to the driving agent by outcome.",
    ["outcome"],  # values: "released", "applied", "declined", "invalid"
)

# PDF disclosure consent decisions (pdf-disclosure-consent.md section 9).
PDF_DISCLOSURE_CONSENT_TOTAL = Counter(
    "moneybin_pdf_disclosure_consent_total",
    "PDF disclosure consent decisions by outcome and how consent was given.",
    # outcome: "approved", "declined", "timeout", "expired"; approved_via:
    # "prompt", "agent_relay", "cli_prompt", "cli_flag", "remembered".
    ["outcome", "approved_via"],
)

# Remote consent gate decisions (remote-consent-gate.md), one per gated MCP call.
MCP_SHARING_CONSENT_TOTAL = Counter(
    "moneybin_mcp_sharing_consent_total",
    "Consent decisions for MCP calls that arrive over a network.",
    ["decision"],  # values: "not_required", "allowed", "refused"
)

# Sign-convention gate outcomes (ImportService._gate_pdf_sign_convention). A
# false-positive card detection would silently invert a real ledger, so this
# safety-critical gate needs the same visibility as the bridge egress above.
# "proposed" = an auto-derived negative_is_income inversion raised for
# confirmation; "confirmed" = ratified via confirm=True; "overridden" = a
# caller supplied an explicit sign= that overruled the detector.
PDF_SIGN_GATE_TOTAL = Counter(
    "moneybin_pdf_sign_gate_total",
    "PDF sign-convention gate outcomes by resolution.",
    ["outcome"],  # values: "proposed", "confirmed", "overridden"
)

# Tabular imports can infer the same whole-ledger inversion from a ``credit``
# header. Keep its outcomes separate from PDFs so an unexpected rise points to
# the channel whose detector needs attention.
TABULAR_SIGN_GATE_TOTAL = Counter(
    "moneybin_tabular_sign_gate_total",
    "Tabular sign-convention gate outcomes by resolution.",
    ["outcome"],  # values: "proposed", "confirmed", "overridden"
)

# ── MCP elicitation ──────────────────────────────────────────────────────────

# "requested" records an SDK attempt, not delivery or display. Keep "answered"
# and "timeout" separate from malformed replies and transport failures.
MCP_ELICITATIONS_TOTAL = Counter(
    "moneybin_mcp_elicitations_total",
    "MCP form availability, requests and outcomes by call site.",
    (
        "site",
        "outcome",
    ),  # no_session, unsupported, requested, answered, timeout, invalid_response, error
)

# ── Smart import confirmation ────────────────────────────────────────────────

IMPORT_CONFIRMATIONS_TOTAL = Counter(
    "moneybin_import_confirmations_total",
    "First-encounter confirms by channel, tier, and outcome.",
    ("channel", "tier", "outcome"),
)

IMPORT_DETECTION_SCORE = Histogram(
    "moneybin_import_detection_score",
    "Distribution of normalized confidence score across all detections.",
    # score_mapping in column_mapper.py emits a discrete set today:
    # {0.40, 0.75, 0.85, 1.0}. Buckets are aligned to that distribution so
    # the histogram's high-band buckets aren't permanently empty (which
    # would make tuning t_high above 0.85 functionally equivalent to 0.86).
    # If score_mapping evolves to a continuous distribution, re-fan these.
    buckets=(0.0, 0.4, 0.75, 0.85, 1.0),
)

IMPORT_SELF_ACCEPT_TOTAL = Counter(
    "moneybin_import_self_accept_total",
    "Agent self-accepts at `high` (zero until calibration gate opens).",
    ("channel",),
)

IMPORT_OVERRIDE_TOTAL = Counter(
    "moneybin_import_override_total",
    "Confirms that supplied a mapping override; high values flag weak detection.",
    ("channel",),
)

IMPORT_KNOWN_FORMAT_REUSE_TOTAL = Counter(
    "moneybin_import_known_format_reuse_total",
    "Silent reuses of a confirmed layout (mastery-curve KPI).",
    ("channel",),
)

IMPORT_REVALIDATION_FAILURE_TOTAL = Counter(
    "moneybin_import_revalidation_failure_total",
    "Known layout that failed the replay/validation guard and re-surfaced.",
    ("channel",),
)
# Wired: ImportService._import_tabular refuses a saved layout that no longer
# fits its file — the header position it implies lands on a transaction row —
# and records it here. That is
# the first replay check to land; column-presence and header-drift checks on
# the matched_format path are still trusted without verification, so a rise
# here means a saved format stopped reading its own file, not that every kind
# of drift is caught.


# ── SQLMesh transforms ───────────────────────────────────────────────────────

SQLMESH_RUN_DURATION_SECONDS = Histogram(
    "moneybin_sqlmesh_run_duration_seconds",
    "Duration of SQLMesh model runs in seconds",
    ["model"],
)

MATERIALIZED_RESTATE_TOTAL = Counter(
    "moneybin_materialized_restate_total",
    "Restates of materialized models after an app write, by the app table "
    "written; outcome is applied, failed, or unbuilt (no warehouse yet)",
    ["input", "outcome"],
)

_FX_ACCOUNTING_GRAINS = (
    "conversion",
    "currency_lot",
    "realized_fx_gain",
)
_FX_ACCOUNTING_REASONS = (
    "complete",
    "incomplete_shape",
    "missing_leg",
    "unknown_currency",
    "missing_home_currency",
    "missing_valuation_rate",
    "negative_inventory",
    "incomplete_history",
    "unsupported_method",
)

FX_ACCOUNTING_ROWS = Gauge(
    "moneybin_fx_accounting_rows",
    "Current derived FX accounting rows by grain and coverage reason.",
    ["grain", "coverage_reason"],
)


def set_fx_accounting_rows(grain: str, coverage_reasons: Iterable[str | None]) -> None:
    """Replace one FX accounting grain's bounded coverage counts."""
    if grain not in _FX_ACCOUNTING_GRAINS:
        raise ValueError(f"Unknown FX accounting grain: {grain}")

    reasons = tuple(reason or "complete" for reason in coverage_reasons)
    unknown_reasons = set(reasons).difference(_FX_ACCOUNTING_REASONS)
    if unknown_reasons:
        raise ValueError("Unknown FX accounting coverage reason")

    for reason in _FX_ACCOUNTING_REASONS:
        FX_ACCOUNTING_ROWS.labels(grain=grain, coverage_reason=reason).set(
            reasons.count(reason)
        )


# ── Export delivery ──────────────────────────────────────────────────────────

EXPORT_RUNS_TOTAL = Counter(
    "moneybin_export_runs_total",
    "Export run outcomes.",
    ["subject_kind", "format", "destination_kind", "redaction_mode", "outcome"],
)

EXPORT_DURATION_SECONDS = Histogram(
    "moneybin_export_duration_seconds",
    "Export run duration.",
    ["subject_kind", "format", "destination_kind", "redaction_mode"],
)

# Counted separately from EXPORT_RUNS_TOTAL rather than as a failure outcome on
# it: the artifact really was published, so the run is a success and only the
# receipt was lost. `reason` is the exception type name — never its message,
# which for a lock or attach failure carries the database path.
EXPORT_RECEIPT_FAILURES_TOTAL = Counter(
    "moneybin_export_receipt_failures_total",
    "Published exports whose receipt could not be recorded to the audit log.",
    ["destination_kind", "reason"],
)

# ── Deduplication ─────────────────────────────────────────────────────────────

DEDUP_MATCHES_TOTAL = Counter(
    "moneybin_dedup_matches_total",
    "Total duplicate records matched and merged",
    ["match_tier", "decided_by"],
)

DEDUP_PAIRS_SCORED = Counter(
    "moneybin_dedup_pairs_scored_total",
    "Total candidate pairs scored by the matching engine",
)

DEDUP_REVIEW_PENDING = Gauge(
    "moneybin_dedup_review_pending",
    "Number of match proposals awaiting user review",
)

DEDUP_MATCH_CONFIDENCE = Histogram(
    "moneybin_dedup_match_confidence",
    "Distribution of match confidence scores",
)

TRANSACTION_ID_ALIASES_WRITTEN_TOTAL = Counter(
    "moneybin_transaction_id_aliases_written_total",
    "Superseded transaction ids appended to the alias forwarding map",
)

# Separate from the alias count because they answer different questions: the
# aliases say how often the canonical id moved, this says how much of the user's
# own curation rode along. A re-key that silently stopped carrying curation shows
# up only here.
TRANSACTION_CURATION_FORWARDED_TOTAL = Counter(
    "moneybin_transaction_curation_forwarded_total",
    "Curation rows moved onto a transaction's new canonical id after a re-key",
)

# The inverse of the counter above, and its own metric rather than a decrement:
# a re-key that carries curation and a reversal that hands it back are different
# events, and netting them to zero would hide a merge/undo loop that is losing
# rows on one of the two legs.
TRANSACTION_CURATION_RESTORED_TOTAL = Counter(
    "moneybin_transaction_curation_restored_total",
    "Curation rows returned to their own transaction when a merge was reversed",
)

# The only counter here that measures an *undo* of something the user decided,
# which is why it exists separately from DEDUP_MATCHES_TOTAL: a regression that
# starts retiring more often is invisible in the match counts and shows up only
# as transfers quietly going missing. `cause` separates the two mechanisms that
# can do it, matching the two explanations the CLI is allowed to print.
TRANSFER_RETIREMENTS_TOTAL = Counter(
    "moneybin_transfer_retirements_total",
    "Accepted transfers reversed because a dedup collapse invalidated them",
    ["cause"],
)

PENDING_MATCHES_RETIRED_TOTAL = Counter(
    "moneybin_pending_matches_retired_total",
    "Undecided match proposals retired because Plaid removed a transaction they name",
)

# ── Transfer detection ───────────────────────────────────────────────────────

TRANSFER_PAIRS_SCORED = Counter(
    "moneybin_transfer_pairs_scored_total",
    "Total transfer candidate pairs scored by the matching engine",
)

TRANSFER_MATCHES_PROPOSED = Counter(
    "moneybin_transfer_matches_proposed_total",
    "Total transfer pairs proposed for review",
)

TRANSFER_MATCH_CONFIDENCE = Histogram(
    "moneybin_transfer_match_confidence",
    "Distribution of transfer match confidence scores",
)

# ── Multi-currency integrity ─────────────────────────────────────────────────

PROFILE_CURRENCIES = Gauge(
    "moneybin_profile_currencies",
    "Distinct known currencies held across transactions, accounts, and balances",
)

UNKNOWN_CURRENCY_ROWS = Gauge(
    "moneybin_unknown_currency_rows",
    "Rows whose currency is unknown, so their amounts join no total",
    ["grain"],
)

# ── Exchange rates ───────────────────────────────────────────────────────────

FX_RATE_ROWS_WRITTEN_TOTAL = Counter(
    "moneybin_fx_rate_rows_written_total",
    # Rows the append-only insert actually wrote — a re-fetched rate is dropped
    # and must not count, so a flat counter means a stalled rate feed.
    "Exchange rates written to raw.exchange_rates, by source_type",
    ["source_type"],
)

FX_RATE_RESOLUTION_TOTAL = Counter(
    "moneybin_fx_rate_resolution_total",
    # Which layer answered. A rising 'fetched' share against flat 'cached' means
    # the cache is not being reused; a rising 'unavailable' means conversion is
    # silently degrading to per-currency segmentation for real users.
    "Rate resolutions by outcome (override / cached / fetched / unavailable)",
    ["outcome"],
)

FX_RATE_BACKFILL_PAIRS_TOTAL = Counter(
    "moneybin_fx_rate_backfill_pairs_total",
    # Per pair, not per rate: a backfill asks the provider once per currency
    # pair and gets a whole span back, so pairs — not rows — is the call count.
    # 'failed' rising against flat 'planned' means every refresh is now leaving
    # conversion gaps that a report will surface as a hard error later, far
    # from the outage that caused them.
    # 'unusable' and 'future_dated' are counted at plan time, before a pair
    # exists to call: the currency came out of `core.*` in a shape no provider
    # can address, or every row carrying it is dated past the window's end.
    # 'unsupported' is counted after the call and is the one outcome that never
    # resolves itself — rising against flat 'planned' means a currency needs a
    # manual rate, not a retry.
    # 'discarded' is the only outcome that can coincide with a successful write:
    # the provider answered and the answer did not cover the window — part of it
    # was dropped, or the series began after the window did or stopped before it
    # did — so it rises on a pair whose coverage is merely incomplete rather
    # than absent.
    "Exchange-rate backfill pairs by outcome "
    "(planned / failed / unusable / future_dated / unsupported / discarded)",
    ["outcome"],
)

FX_RATE_FETCH_DURATION_SECONDS = Histogram(
    "moneybin_fx_rate_fetch_duration_seconds",
    # A fetch reaches the network, so latency is the signal a provider is
    # degrading before it starts failing outright.
    "Duration of one exchange-rate fetch (seconds), by source_type",
    ["source_type"],
)

# The rate spine's per-outcome coverage counts (Requirement 12 of
# reports-net-worth-sql-surface.md) would land with the work that consumes the
# spine, not here — every gauge in that family is set from a Python SQLMesh
# model (fct_currency_lots.py, fct_realized_fx_gains.py,
# bridge_currency_conversions.py all call set_fx_accounting_rows), and the
# three rate-spine models are plain .sql with no equivalent hook. A labeled
# Gauge emits no sample until a child is instantiated, so declaring one now
# would put a metric in the registry that never appears in a scrape at all:
# absent rather than zero, which reads as "not collected" and is worse than an
# honestly missing metric.
#
# The two gauges below are not that case: both are **unlabeled**, so — unlike
# a labeled gauge with no child — they emit a sample the instant the process
# starts, whether or not currency_integrity has ever run. Doctor's
# currency_integrity check (doctor_service.py) sets them, each from its own
# COUNT in its own try/except, so an install whose core layer predates the
# rate spine or the net-worth rung skips one gauge without failing the check
# or the other gauge.

FX_RATE_SPINE_ROWS = Gauge(
    "moneybin_fx_rate_spine_rows",
    "Rows in core.fct_exchange_rates_daily",
)

NET_WORTH_UNPRICED_DATES = Gauge(
    "moneybin_net_worth_unpriced_dates",
    # A date where a held currency had no rate, so reports.net_worth's
    # measures are NULL there by design (fail-closed) rather than silently
    # partial — this gauge is how an operator notices without querying.
    "Dates on which reports.net_worth is null because a held currency has no rate",
)

NET_WORTH_UNANCHORED_ACCOUNTS = Gauge(
    "moneybin_net_worth_unanchored_accounts",
    # Nonzero means the latest reports.net_worth total is NULL (Requirement 14);
    # set by doctor's net_worth_unanchored_accounts check.
    "Accounts in net worth holding value with no balance observation",
)

NET_WORTH_STALE_BALANCE_ACCOUNTS = Gauge(
    "moneybin_net_worth_stale_balance_accounts",
    "Accounts in net worth whose latest observed balance is older than "
    "doctor.balance_staleness_threshold_days",
)

# ── Categorization ────────────────────────────────────────────────────────────

CATEGORIZATION_AUTO_RATE = Gauge(
    "moneybin_categorization_auto_rate",
    "Fraction of transactions auto-categorized (0.0–1.0)",
)

CATEGORIZATION_RULES_FIRED_TOTAL = Counter(
    "moneybin_categorization_rules_fired_total",
    "Total categorization rule firings by rule",
    ["rule_id"],
)

CATEGORIZE_ITEMS_TOTAL = Counter(
    "moneybin_categorize_items_total",
    "Number of items processed by categorize_items, by outcome",
    ["outcome"],
)

CATEGORIZE_DURATION_SECONDS = Histogram(
    "moneybin_categorize_duration_seconds",
    "Wall-clock duration of CategorizationService.categorize_items calls",
)

CATEGORIZE_ERRORS_TOTAL = Counter(
    "moneybin_categorize_errors_total",
    "Number of categorize_items calls that raised before returning a result",
)

CATEGORIZE_ASSIST_CALLS_TOTAL = Counter(
    "moneybin_categorize_assist_calls_total",
    "Number of categorize_assist invocations (MCP + CLI)",
    ["surface"],
)

CATEGORIZE_ASSIST_TXNS_RETURNED_TOTAL = Counter(
    "moneybin_categorize_assist_txns_returned_total",
    "Total redacted transactions returned across all categorize_assist calls",
)

CATEGORIZE_ASSIST_DURATION_SECONDS = Histogram(
    "moneybin_categorize_assist_duration_seconds",
    "Duration of categorize_assist server-side processing (excludes LLM time)",
)

CATEGORIZE_MATCH_OUTCOME_TOTAL = Counter(
    "moneybin_categorize_match_outcome_total",
    "Categorization matcher outcome by lookup shape and signal source.",
    # outcome: exemplar | exact | contains | regex | none
    # shape: description_only | memo_only | both
    ["outcome", "shape"],
)

CATEGORIZE_WRITE_SKIPPED_PRECEDENCE_TOTAL = Counter(
    "moneybin_categorize_write_skipped_precedence_total",
    "Categorization writes skipped because a higher-priority source already "
    "categorized the row.",
    ["src_existing", "src_attempted"],
)

CATEGORIZE_PROVIDER_NATIVE_TOTAL = Counter(
    "moneybin_categorize_provider_native_total",
    "Categorizations assigned from a provider's native categorization. "
    "trigger='sweep' is the automatic pass over still-uncategorized rows — "
    "apply_plaid_categories and apply_source_category_map, told apart by the "
    "source_type label; trigger='backfill' is the explicit "
    "improve_ai_categories upgrade pass over categorized_by='ai' rows.",
    ["source_type", "trigger"],
)

CATEGORY_SOURCE_MAPPING_OUTCOMES_TOTAL = Counter(
    "moneybin_category_source_mapping_outcomes_total",
    "Outcomes of curating one imported category term into "
    "app.category_source_map (categories mappings set/remove, taxonomy_set).",
    # outcome: added | updated | removed | refused
    ["outcome"],
)

AUTO_RULE_PATTERN_DOWNGRADED_TOTAL = Counter(
    "moneybin_auto_rule_pattern_downgraded_total",
    "Machine-invented auto-rule patterns proposed as 'exact' rather than "
    "'contains' because they fell below the minimum contains length.",
)

AUTO_RULE_BROAD_PENDING = Gauge(
    "moneybin_auto_rule_broad_pending",
    "Pending auto-rule proposals flagged broad — blast radius disproportionate "
    "to evidence. Set on each review() call.",
)

AUTO_RULE_BROAD_ACCEPT_BLOCKED_TOTAL = Counter(
    "moneybin_auto_rule_broad_accept_blocked_total",
    "Accept attempts on a broad auto-rule proposal refused for want of an "
    "explicit allow_broad override.",
)

AUTO_RULE_UNSELECTIVE_ACCEPT_BLOCKED_TOTAL = Counter(
    "moneybin_auto_rule_unselective_accept_blocked_total",
    "Accept attempts on a proposal whose 'contains' pattern is too short to "
    "discriminate, refused for want of an explicit allow_broad override. "
    "Catches proposals already in app.proposed_rules from before the "
    "proposal-time downgrade (_invented_match_type) shipped.",
)

RULE_CREATE_UNSELECTIVE_CONTAINS_BLOCKED_TOTAL = Counter(
    "moneybin_rule_create_unselective_contains_blocked_total",
    "Direct rule-creation attempts refused because a 'contains' pattern was "
    "too short to discriminate — it would match unrelated merchants. Blocked "
    "unless the caller passes allow_broad.",
)

RULE_CREATE_CONFLICT_BLOCKED_TOTAL = Counter(
    "moneybin_rule_create_conflict_blocked_total",
    "Rule-creation attempts refused because an active rule already owns the "
    "same canonical matcher and assigns a different category. The proposal is "
    "recorded in app.rule_conflicts rather than activated. surface names the "
    "creation path that was refused.",
    ["surface"],
)

RULE_CONFLICTS_PENDING = Gauge(
    "moneybin_rule_conflicts_pending",
    "Rule conflicts awaiting a user decision. Set on each review() call and "
    "after any resolution or undo.",
)

RULE_CONFLICT_RESOLVED_TOTAL = Counter(
    "moneybin_rule_conflict_resolved_total",
    "Rule conflicts settled by an explicit user decision, by resolution: "
    "replace supersedes the existing rule, reprioritize activates the proposal "
    "beside it, cancel keeps live state.",
    ["resolution"],
)

CATEGORIZE_SKIPPED_CONFIDENCE_TOTAL = Counter(
    "moneybin_categorize_skipped_confidence_total",
    "Provider-native categorizations skipped at the confidence gate. "
    "reason='below_gate' is a genuine low-confidence rejection (gate-tuning "
    "signal); reason='unknown' is an absent/unmapped confidence level (a "
    "data-quality signal) — kept distinct so one isn't misread as the other. "
    "trigger distinguishes the sweep pass (apply_plaid_categories) from the "
    "backfill pass (improve_ai_categories) — see CATEGORIZE_PROVIDER_NATIVE_TOTAL.",
    ["source_type", "reason", "trigger"],
)

# Metric names retain the historical `apply` prefix even after the MCP tool
# was renamed to `transactions_categorize_commit` (2026-05-17). Prometheus
# metric renames break downstream dashboards and alerts; treat the name as
# part of the public surface and only rename if a coordinated rollout is
# planned.
CATEGORIZE_APPLY_POST_COMMIT_DURATION_SECONDS = Histogram(
    "moneybin_categorize_apply_post_commit_duration_seconds",
    "Latency of the snowball categorize_pending call triggered after every "
    "transactions_categorize_commit invocation.",
)

CATEGORIZE_APPLY_POST_COMMIT_ROWS_AFFECTED = Histogram(
    "moneybin_categorize_apply_post_commit_rows_affected",
    "Number of rows the snowball fan-out categorized per batch.",
    # Default Prometheus buckets target seconds (max 10) and collapse all
    # batch sizes >10 into +Inf. These buckets span the expected 0–50k row
    # range so the distribution stays useful on dashboards.
    buckets=(0, 1, 5, 25, 100, 500, 2_500, 10_000, 50_000, float("inf")),
)

# Per-merchant labels can grow with the number of system-created merchants
# (categorization-matching-mechanics.md §Open questions: "no cap in v1"). The
# metric is gauge-only and written only when an exemplar is appended, so
# label cardinality is bounded by the merchant population — acceptable for v1.
MERCHANT_EXEMPLAR_COUNT = Gauge(
    "moneybin_merchant_exemplar_count",
    "Per-merchant exemplar set size; alarm if any merchant exceeds 200 — "
    "may indicate need for graduation to a generalized pattern.",
    ["merchant_id"],
)

# ── Account identity resolution ──────────────────────────────────────────────

ACCOUNT_LINK_OUTCOMES_TOTAL = Counter(
    "moneybin_account_link_outcomes_total",
    "Outcomes of cross-source account identity resolution (AccountResolver)",
    ["result"],
)

ACCOUNT_NAMES_WRITTEN_TOTAL = Counter(
    "moneybin_account_names_written_total",
    "Account names written, by where the name came from (confirmed, "
    "source_label, suggested, renamed).",
    ["origin"],
)

ACCOUNT_REFERENCES_TOTAL = Counter(
    "moneybin_account_references_total",
    "Account references resolved, by what matched (id, current_name, "
    "former_name, missing) and surface (cli, mcp).",
    ["outcome", "surface"],
)

ACCOUNT_NAME_REVIEWS_PENDING = Gauge(
    "moneybin_account_name_reviews_pending",
    "Accounts whose name MoneyBin made up or changed and has not settled with "
    "the user.",
)

ACCOUNT_IDS_REISSUED_TOTAL = Counter(
    "moneybin_account_ids_reissued_total",
    "Account ids MoneyBin did not issue, by what `db reissue-account-ids` did "
    "with them (replaced, held).",
    ["outcome"],
)

ACCOUNT_LINK_REVIEW_PENDING = Gauge(
    "moneybin_account_link_review_pending",
    "Current count of pending account_link_decisions.",
)

ACCOUNT_LINK_CONFIDENCE = Histogram(
    "moneybin_account_link_confidence",
    "Resolution confidence stamped onto a queued account-link decision. A "
    "per-signal constant, so this describes which rungs fire rather than how "
    "strong any one proposal is — it is the distribution of what gets "
    "persisted to account_link_decisions.confidence_score, nothing more. For "
    "evidence about a specific pair, see ACCOUNT_LINK_OVERLAP_RATIO.",
)

ACCOUNT_LINK_OVERLAP_RATIO = Histogram(
    "moneybin_account_link_overlap_ratio",
    "Share of an incoming ledger that a candidate account already holds, over "
    "the period both cover, for every candidate an import gate surfaced. Unlike "
    "ACCOUNT_LINK_CONFIDENCE this varies with the two accounts in front of the "
    "reviewer, so it is the one that says whether the gate is asking real "
    "questions: mass near 1.0 is genuine twins found, mass near 0.0 is the gate "
    "spending a confirmation on pairs the evidence already separates. Candidates "
    "with no comparable period are absent rather than 0 — that is absence of "
    "evidence, and ACCOUNT_LINK_OVERLAP_PROBES_TOTAL counts it.",
    # Both tails carry the signal, so neither collapses: 0.0 is its own bucket
    # because a measurable pair sharing nothing is a wasted confirmation, not a
    # rounding of 0.03, and 0.9/0.99 separate a near-twin from an exact one.
    buckets=(0.0, 0.05, 0.25, 0.5, 0.75, 0.9, 0.99, 1.0),
)

ACCOUNT_LINK_OVERLAP_PROBES_TOTAL = Counter(
    "moneybin_account_link_overlap_probes_total",
    "Ledger-overlap probes behind an account-merge proposal, by whether the two "
    "ledgers shared a period the probe could compare at all. Alarm when "
    "'unmeasurable' climbs while 'measurable' stays flat: schema or source drift "
    "can silently reduce every merge prompt to prose with no evidence in it, and "
    "no surface renders differently when that happens.",
    ["result"],
)

DUPLICATE_ACCOUNT_PAIRS = Gauge(
    "moneybin_duplicate_account_pairs",
    "Account pairs at one institution whose transactions mirror each other — "
    "one account likely imported under two identities, double-counting it. "
    "Left untouched when the check cannot run, so a skip never reads as zero.",
)

# ── Merchant identity resolution ─────────────────────────────────────────────

MERCHANT_LINK_REVIEW_PENDING = Gauge(
    "moneybin_merchant_link_review_pending",
    "Current count of pending merchant_link_decisions (distinct provider ids).",
)

MERCHANT_LINK_CONFIDENCE = Histogram(
    "moneybin_merchant_link_confidence",
    "Resolution confidence for merchant-link candidate proposals.",
)

MERCHANT_RESOLUTION_OUTCOME_TOTAL = Counter(
    "moneybin_merchant_resolution_outcome_total",
    "Merchant entity-id resolution ladder outcome per resolved transaction.",
    # outcome: adopted | auto_bound | proposed | minted
    ["outcome"],
)

MERCHANT_LINK_OUTCOMES_TOTAL = Counter(
    "moneybin_merchant_link_outcomes_total",
    "Outcomes of merchant-link review decisions via identity_links_decide.",
    # outcome: accepted | rejected
    ["outcome"],
)

# ── Investments ──────────────────────────────────────────────────────────────

INVESTMENT_EVENTS_RECORDED_TOTAL = Counter(
    "moneybin_investment_events_recorded_total",
    "Investment ledger rows written to raw.manual_investment_transactions, by "
    "taxonomy type. A reinvest increments twice (acquisition + income leg).",
    labelnames=("type",),
)

INVESTMENT_SOURCE_CHOICE_ACCOUNTS = Gauge(
    "moneybin_investment_source_choice_accounts",
    "Accounts with each investment source chosen (app.account_settings."
    "investment_source_type), refreshed when the investment_source_overlap "
    "doctor check runs.",
    ["investment_source_type"],
)

RECONCILIATION_UNRECONCILED_ACCOUNTS = Gauge(
    "moneybin_reconciliation_unreconciled_accounts",
    "Accounts whose derived figures are unreconciled, by ledger (investment; "
    "cash reserved for MB-89), refreshed when the investment_source_overlap "
    "doctor check runs.",
    ["ledger"],
)

SECURITY_RESOLUTION_OUTCOMES_TOTAL = Counter(
    "moneybin_security_resolution_outcomes_total",
    "Security-reference resolution outcomes by winning rung: cusip | isin | "
    "ticker | name (resolved), or unresolved | ambiguous (raised).",
    labelnames=("rung",),
)

INVESTMENT_MATCH_PROPOSALS_TOTAL = Counter(
    "moneybin_investment_match_proposals_total",
    "Committed investment planner dispositions",
    ["band", "outcome"],
)

INVESTMENT_MATCH_DURATION_SECONDS = Histogram(
    "moneybin_investment_match_duration_seconds",
    "Investment matching operation duration",
    ["operation"],
)

INVESTMENT_MATCH_DECISIONS_TOTAL = Counter(
    "moneybin_investment_match_decisions_total",
    "Committed first human investment decisions and subsequent reversals",
    ["decision", "auto_eligible"],
)


# ── MCP server ────────────────────────────────────────────────────────────────

# Recorded once per call in ValidationErrorMiddleware.on_call_tool
# (mcp/middleware.py) — the single boundary every tools/call request passes
# through, whether it succeeds, is translated to a validation-error envelope,
# or raises something else. No per-tool opt-in.
MCP_TOOL_CALLS_TOTAL = Counter(
    "moneybin_mcp_tool_calls_total",
    "Total MCP tool invocations by tool name",
    ["tool_name"],
)

MCP_TOOL_DURATION_SECONDS = Histogram(
    "moneybin_mcp_tool_duration_seconds",
    "Duration of MCP tool calls in seconds",
    ["tool_name"],
)

# ── Synthetic data ───────────────────────────────────────────────────────────

SYNTHETIC_GENERATED_TRANSACTIONS_TOTAL = Counter(
    "moneybin_synthetic_generated_transactions_total",
    "Total synthetic transactions generated",
    ["persona"],
)

SYNTHETIC_GENERATION_DURATION_SECONDS = Histogram(
    "moneybin_synthetic_generation_duration_seconds",
    "Duration of synthetic data generation runs in seconds",
    ["persona"],
)

SYNTHETIC_RESET_TOTAL = Counter(
    "moneybin_synthetic_reset_total",
    "Total synthetic dataset resets performed",
    ["persona"],
)

DEMO_RUN_TOTAL = Counter(
    "moneybin_demo_run_total",
    "Total `moneybin demo` preset runs performed",
    ["persona"],
)

# ── Database ──────────────────────────────────────────────────────────────────

DB_QUERY_DURATION_SECONDS = Histogram(
    "moneybin_db_query_duration_seconds",
    "Duration of database queries in seconds",
    ["operation"],
)

# Per-operation_type cardinality bounded by the OperationType Literal vocabulary
# (interactive | migration | transform_apply | backup). A new operation class
# requires a typed update at both call sites — pyright catches mis-spellings.
DB_WRITE_LOCK_TIMEOUT_TOTAL = Counter(
    "moneybin_db_write_lock_timeout_total",
    "Write-lock acquisitions that exhausted the 10s timeout, by operation type.",
    ["operation_type"],
)

# Per-reason cardinality bounded by CheckpointReason Literal vocabulary
# (post_migration | post_transform | pre_backup | post_compact |
# post_large_import). New boundaries require updating both this label vocab
# and the typed Literal in src/moneybin/db_lock/_types.py.
DB_CHECKPOINT_TOTAL = Counter(
    "moneybin_db_checkpoint_total",
    "CHECKPOINT calls at durable boundaries, by reason.",
    ["reason"],
)

# ── Audit log ────────────────────────────────────────────────────────────────

audit_events_emitted_total = Counter(
    "moneybin_audit_events_emitted_total",
    "Audit log events written to app.audit_log.",
    ["action", "actor"],
)

app_mutation_audit_emitted_total = Counter(
    "moneybin_app_mutation_audit_emitted_total",
    "Protected app.* mutations that emitted a paired audit row, by repository "
    "and action. Counts at the *Repo boundary; audit_events_emitted_total counts "
    "at the AuditService boundary. A repo that mutates without going through "
    "BaseRepo._emit_audit() shows up as a gap between the two — the "
    "contract-violation signal Invariant 10 exists to catch.",
    ["repository", "action"],
)

audit_undo_total = Counter(
    "moneybin_audit_undo_total",
    "system_audit_undo invocations by outcome (success, not_found, "
    "already_undone, cascade_blocked, no_path, value_inadmissible, "
    "confirmation_mismatch). One "
    "increment per undo attempt.",
    ["outcome"],
)

audit_undo_rows_reversed_total = Counter(
    "moneybin_audit_undo_rows_reversed_total",
    "Audit rows inverted by successful undos (markers and no-ops excluded).",
)

# ── Sync (moneybin-sync pull/connect lifecycle) ────────────────────────────

SYNC_SCHEDULE_OPERATIONS_TOTAL = Counter(
    "moneybin_sync_schedule_operations_total",
    "Desktop schedule operations by mechanism and bounded outcome",
    ["operation", "mechanism", "outcome"],
)

SYNC_SCHEDULE_ATTEMPTS_TOTAL = Counter(
    "moneybin_sync_schedule_attempts_total",
    "Desktop scheduled attempts by mechanism and bounded outcome",
    ["mechanism", "outcome"],
)

SYNC_PULL_DURATION_SECONDS = Histogram(
    "moneybin_sync_pull_duration_seconds",
    "End-to-end duration of SyncService.pull() (trigger + fetch + load + remove).",
    ["provider"],
)

SYNC_PULL_OUTCOMES_TOTAL = Counter(
    "moneybin_sync_pull_outcomes_total",
    "Pull outcomes by provider and status (success or failed).",
    ["provider", "status"],
)

SYNC_INGESTION_OUTCOMES_TOTAL = Counter(
    "moneybin_sync_ingestion_outcomes_total",
    "New durable sync job ingestion outcomes by provider (committed or failed).",
    ["provider", "status"],
)

SYNC_REFRESH_OUTCOMES_TOTAL = Counter(
    "moneybin_sync_refresh_outcomes_total",
    "Actual local sync refresh attempts by provider (complete or failed).",
    ["provider", "status"],
)

SYNC_PARTIAL_SCOPES_TOTAL = Counter(
    "moneybin_sync_partial_scopes_total",
    "Incomplete source scopes in newly committed jobs (partial, failed or deferred).",
    ["provider", "status"],
)

SYNC_PULL_TRANSACTIONS_LOADED = Counter(
    "moneybin_sync_pull_transactions_loaded_total",
    "Transactions loaded into raw.{provider}_transactions per pull.",
    ["provider"],
)

SYNC_INSTITUTION_ERRORS_TOTAL = Counter(
    "moneybin_sync_institution_errors_total",
    "Per-institution sync errors by Plaid error_code (ITEM_LOGIN_REQUIRED, "
    "INSTITUTION_DOWN, RATE_LIMIT_EXCEEDED, etc.).",
    ["error_code"],
)

SYNC_AUTH_REFRESH_OUTCOMES = Counter(
    "moneybin_sync_auth_refresh_outcomes_total",
    "Refresh-token rotation outcomes: success (rotated and retry succeeded), "
    "failed (refresh endpoint rejected the token, user must re-login), or "
    "second_401 (refresh succeeded but retry still got 401 — token-store drift).",
    ["outcome"],
)

SYNC_CONNECT_OUTCOMES = Counter(
    "moneybin_sync_connect_outcomes_total",
    "Connect-flow outcomes by terminal status (connected, failed, timeout).",
    ["status"],
)

SYNC_DISCONNECT_OUTCOMES = Counter(
    "moneybin_sync_disconnect_outcomes_total",
    "Disconnect outcomes by scope: remote (server connection removed, local "
    "rows kept), purged (server connection removed and its local rows "
    "deleted), purged_orphan (local rows deleted for an item the server no "
    "longer listed).",
    ["scope"],
)

SYNC_PURGE_ROWS_DELETED = Counter(
    "moneybin_sync_purge_rows_deleted_total",
    "Raw rows deleted by a purging sync disconnect, per table.",
    ["table"],
)

SYNC_SERVER_ADDRESS_OUTCOMES = Counter(
    "moneybin_sync_server_address_outcomes_total",
    "Attempts to save a profile's sync server address at login, by surface "
    "(cli, mcp) and outcome (saved, replaced, unreachable, rejected, declined, "
    "timed_out, prompt_unavailable, override_conflict).",
    ["surface", "outcome"],
)

# ── Investments sync ─────────────────────────────────────────────────────────

SYNC_INVESTMENTS_RECORDS_LOADED = Counter(
    "moneybin_sync_investments_records_loaded_total",
    "Investment records loaded per sync by raw table",
    ["table"],
)

INVESTMENT_AMOUNT_DRIFT_ROWS_TOTAL = Counter(
    "moneybin_investment_amount_drift_rows_total",
    "Plaid investment rows whose |amount| reconciles under neither fee convention",
)

PRICE_ROWS_WRITTEN_TOTAL = Counter(
    "moneybin_price_rows_written_total",
    # Rows the append-only insert actually wrote — a re-reported observation is
    # dropped and must not count, so a flat counter means a stalled price feed.
    "Price observations written to raw.security_prices, by source_type",
    ["source_type"],
)

PRICE_REFRESH_DURATION_SECONDS = Histogram(
    "moneybin_price_refresh_duration_seconds",
    # A refresh reaches the network, so latency is the signal that a provider is
    # degrading before it starts failing outright.
    "Duration of one price adapter's fetch (seconds), by source_type",
    ["source_type"],
)

PRICE_REFRESH_SECURITIES_TOTAL = Counter(
    "moneybin_price_refresh_securities_total",
    # Partial success is the normal shape of a refresh: some securities price,
    # some have no feed key, some fail at the provider. Without this the split
    # exists only in a CLI string nobody records.
    "Securities per price refresh by source_type and outcome "
    "(written / failed / skipped)",
    ["source_type", "outcome"],
)

PRICE_RESOLUTION_STATUS_TOTAL = Counter(
    "moneybin_price_resolution_status_total",
    # A rise in the 'unpriced' share is the first sign a feed stopped matching
    # securities. Recorded per full holdings read, so read it as a ratio between
    # statuses over a window, not as an absolute count of positions.
    "Holdings valuation outcomes by status (valued / carried_forward / "
    "unpriced / unreconstructable / withheld)",
    ["status"],
)

PRICE_STALENESS_DAYS = Gauge(
    "moneybin_price_staleness_days",
    # One number answering "how old is the oldest price my net worth rests on".
    # Scoped to positions that actually publish a figure: an unpriced position
    # has no age, and counting it as infinitely stale would bury the real answer.
    # NaN when NO position carries one — a total outage must not read as 0, which
    # is what a same-day close reports and therefore the healthiest value here.
    "Largest days_since_observed across held securities carrying a market value; "
    "NaN when none do",
)

SECURITY_LINK_OUTCOMES_TOTAL = Counter(
    "moneybin_security_link_outcomes_total",
    "SecurityResolver ladder outcomes per resolved security",
    ["result"],
)

SECURITY_LINK_DECISION_OUTCOMES_TOTAL = Counter(
    "moneybin_security_link_decision_outcomes_total",
    "Outcomes of security-link merge review decisions via SecurityLinksService.",
    # outcome: accepted | rejected
    ["outcome"],
)

SECURITY_LINK_REVIEW_PENDING = Gauge(
    "moneybin_security_link_review_pending",
    "Current count of pending security_link_decisions.",
)

# ── User-created reports ─────────────────────────────────────────────────────

USER_REPORT_SAVES_TOTAL = Counter(
    "moneybin_user_report_saves_total",
    "Saves of a user-created report through the lifecycle service.",
    # outcome: saved | rejected
    ["outcome"],
)

USER_REPORT_RUNS_TOTAL = Counter(
    "moneybin_user_report_runs_total",
    "Report executions through the shared catalog, by registry tier. Labeled by "
    "tier so the user tier can be compared against the built-ins it executes "
    "beside — one path, three tiers, is the claim this measures.",
    # tier: builtin | extension | user; outcome: ok | error
    ["tier", "outcome"],
)

USER_REPORT_UNRESOLVED_COLUMNS_TOTAL = Counter(
    "moneybin_user_report_unresolved_columns_total",
    # Read with the drift counter: together they say whether the invisible
    # classification is invisible in practice, or whether users are quietly
    # accumulating masked columns they never asked for.
    "Columns a saved report's derivation could not resolve, counted per save.",
)

USER_REPORT_DRIFT_DETECTED_TOTAL = Counter(
    "moneybin_user_report_drift_detected_total",
    "Saved reports whose stored class map failed its fingerprint check at run "
    "time, by what re-derivation concluded.",
    # resolution: equal (the key moved but every class held) | failed_closed
    ["resolution"],
)

USER_REPORT_RECLASSIFY_TOTAL = Counter(
    "moneybin_user_report_reclassify_total",
    # Watch this one for abuse rather than health: it is the only path that
    # durably lowers a masking floor, so a rising confirm rate against a flat
    # `declined` rate is the signal that the confirm has become a formality
    # people click through. The two confirm outcomes are separate because
    # `--yes` never increments `declined` — collapsed into one `confirmed`
    # label, an assistant supplying the flag unasked is indistinguishable from
    # the human it stands in for, which is the case this counter is watched for.
    "Classification-downgrade attempts on a saved report, by outcome.",
    # outcome: confirmed_prompt | confirmed_flag | declined | no_elicitation
    #          | refused_not_weaker | refused_unknown_column
    #          | refused_revision_moved | refused_derivation_moved
    #          | refused_blank_reason | refused_reason_too_long
    #          | refused_unrelated_drift
    # The two `*_moved` labels report the same message to the caller and are
    # deliberately separate here: one means the stored row was rewritten, the
    # other that derivation's answer changed with the row untouched. Only the
    # second can fire without any write, so collapsing them would hide the one
    # that no concurrent writer explains.
    # `refused_unrelated_drift` is a third thing again: the approved column is
    # fine and something else moved — another output column, or one of the
    # report's parameters — so a sustained rate here means
    # saved reports are going stale faster than their owners re-save them —
    # a backlog signal, not an abuse one.
    ["outcome"],
)


# ── CLI text rendering ───────────────────────────────────────────────────────

# These five persist only on sessions that also write business data:
# `flush_metrics()` returns without flushing when `database_was_written()` is
# false (`observability.py`), so a read-only `reports` run or a stub invocation
# discards its observations at exit. That is deliberate — turning a read-only
# command into a write-lock holder is not a trade this project makes for
# telemetry, and `--wide` is common enough that the lock would land on nearly
# every read. The consequence is that the wide-versus-omitted ratio is a
# directional signal from write-bearing sessions, not a census.
#
# `CLI_STUB_INVOKED_TOTAL` is worse than directional, and the difference is
# worth stating rather than leaving a reader to infer it from the paragraph
# above. A stub prints and returns without writing anything, and one CLI
# process resolves one leaf command, so nothing else in that process can make
# `database_was_written()` true. It therefore increments in memory and reaches
# `app.metrics` on no run at all: `moneybin stats` will not show it, and the
# demand ranking requirement 31 wants is not available from this counter as it
# stands. It is kept because the increment is where the signal would have to be
# recorded either way, and the alternative — a sink that persists without the
# lock — is the trade named above. Removing it, or giving the flush a
# read-safe path, is a decision to take on its own rather than to read off
# this comment.

CLI_WIDE_REQUESTED_TOTAL = Counter(
    "moneybin_cli_wide_requested_total",
    "Times --wide was passed, by command",
    ["command"],
)

CLI_COLUMNS_OMITTED_TOTAL = Counter(
    "moneybin_cli_columns_omitted_total",
    "Times a text render omitted columns from the full projection, by command",
    ["command"],
)

CLI_PAGER_FALLBACK_TOTAL = Counter(
    "moneybin_cli_pager_fallback_total",
    "Pager start fallbacks by command and fixed failure reason",
    ["command", "reason"],  # unavailable | start_failed
)

CLI_PROMPT_OUTCOMES_TOTAL = Counter(
    "moneybin_cli_prompt_outcomes_total",
    "Interactive prompt outcomes by command",
    ["command", "outcome"],  # selected | cancelled | refused
)

CLI_STUB_INVOKED_TOTAL = Counter(
    "moneybin_cli_stub_invoked_total",
    "Times an unimplemented command was invoked, by command",
    ["command"],
)


# ── Authenticated remote access ──────────────────────────────────────────────

REMOTE_DENIALS_TOTAL = Counter(
    "moneybin_remote_denials_total",
    "Remote access refusals by bounded reason and operation",
    ["reason", "operation"],
)
REMOTE_REVOCATIONS_TOTAL = Counter(
    "moneybin_remote_revocations_total",
    "Completed remote authority revocations by bounded reason",
    ["reason"],
)
REMOTE_REQUEST_DURATION_SECONDS = Histogram(
    "moneybin_remote_request_duration_seconds",
    "Remote HTTP duration through actual final send by operation and outcome",
    ["operation", "outcome"],
)
REMOTE_IN_FLIGHT = Gauge(
    "moneybin_remote_in_flight", "Remote HTTP requests awaiting final completion"
)


# ── Histogram units ──────────────────────────────────────────────────────────

# What `moneybin stats` prints after a histogram's sum (requirement 24 of
# `cli-output-coherence.md`). The string renders verbatim, so `s` stays `s`.
#
# Declared here rather than derived from the metric name: nine of these end in
# a suffix naming a *dimension* — `_batch_size`, `_score`, `_confidence`,
# `_ratio`, `_rows_affected` — and what that dimension is counted in lives only
# in the description string, which `app.metrics` does not persist. Deriving
# would force `stats` to omit the unit or guess it.
#
# Not `prometheus_client`'s own `unit=` argument either, which looks like the
# obvious home for this. It appends the unit to the metric name
# (`prometheus_client/metrics.py:36-37`), so `moneybin_import_batch_size`
# becomes `moneybin_import_batch_size_files` — renaming nine metrics and
# splitting each one's persisted history into a frozen old-name row and a
# new-name row starting from zero. `app.metrics` partitions on `metric_name`,
# so `stats` would then print both: the duplicate-line problem requirement 23
# exists to remove.
#
# Kept in step with the declarations above by `test_stats.py`, in both
# directions — a histogram with no unit, and a unit whose histogram is gone,
# each fail their own test.
HISTOGRAM_UNITS: dict[str, str] = {
    "moneybin_remote_request_duration_seconds": "s",
    "moneybin_investment_match_duration_seconds": "s",
    # Durations. The name already ends in `_seconds`; this is what prints, and
    # `s` is what a reader scanning a column of them wants.
    "moneybin_import_duration_seconds": "s",
    "moneybin_inbox_sync_duration_seconds": "s",
    "moneybin_sqlmesh_run_duration_seconds": "s",
    "moneybin_export_duration_seconds": "s",
    "moneybin_fx_rate_fetch_duration_seconds": "s",
    "moneybin_categorize_duration_seconds": "s",
    "moneybin_categorize_assist_duration_seconds": "s",
    "moneybin_categorize_apply_post_commit_duration_seconds": "s",
    "moneybin_mcp_tool_duration_seconds": "s",
    "moneybin_synthetic_generation_duration_seconds": "s",
    "moneybin_db_query_duration_seconds": "s",
    "moneybin_sync_pull_duration_seconds": "s",
    "moneybin_price_refresh_duration_seconds": "s",
    # The nine that are not durations — the reason this table exists.
    "moneybin_import_batch_size": "files",
    "moneybin_categorize_apply_post_commit_rows_affected": "rows",
    "moneybin_pdf_extraction_confidence": "score",
    "moneybin_import_detection_score": "score",
    "moneybin_dedup_match_confidence": "score",
    "moneybin_transfer_match_confidence": "score",
    "moneybin_account_link_confidence": "score",
    "moneybin_merchant_link_confidence": "score",
    "moneybin_account_link_overlap_ratio": "ratio",
}


# ── Metric domains ───────────────────────────────────────────────────────────

# The subsystem `moneybin stats` heads a metric under (requirement 25 of
# `cli-output-coherence.md`). The value renders verbatim as the header, and the
# sections above are where each one comes from.
#
# Declared here rather than split off the metric name, which is what the first
# implementation did. A name's leading token is not a subsystem: Categorization
# alone declares metrics under `categorization_`, `categorize_`, `auto_rule_`,
# `rule_` and `merchant_exemplar_count`, so splitting on the first underscore
# printed one subsystem under four headers that sorting then pushed apart, and
# filed the exemplar gauge beside the unrelated merchant-identity block. Any
# rule short of naming each metric has the same shape — `merchant_exemplar_*`
# and `merchant_link_*` are two subsystems sharing a first word, and no prefix
# separates them without being written down.
#
# Keyed by the name `app.metrics` stores, which for a counter is the
# declaration above minus its `_total`: `flush_to_duckdb` strips that suffix
# off the sample name, so `Counter("moneybin_import_records_total")` persists,
# and reaches `stats`, as `moneybin_import_records`. A key that keeps the
# suffix matches no row and sends the metric to `Other` — which is how this
# table first shipped, silently demoting every counter in the registry while
# gauges and histograms grouped correctly. `test_persistence.py` pins the
# stripping; `HISTOGRAM_UNITS` above needs no such note because a histogram's
# stored name and declared name are already the same string.
#
# Kept in step with the declarations above by `test_stats.py`, in both
# directions — a metric with no domain, and a domain whose metric is gone, each
# fail their own test. An undeclared name still prints, under `Other`: rows
# `app.metrics` kept from a version that has since renamed the metric keep
# their value, the way an undeclared histogram keeps its sum.
METRIC_DOMAINS: dict[str, str] = {
    "moneybin_remote_denials": "Remote access",
    "moneybin_remote_revocations": "Remote access",
    "moneybin_remote_request_duration_seconds": "Remote access",
    "moneybin_remote_in_flight": "Remote access",
    "moneybin_investment_match_decisions": "Investment matching",
    "moneybin_investment_match_proposals": "Investment matching",
    "moneybin_investment_match_duration_seconds": "Investment matching",
    # Import pipeline
    "moneybin_import_records": "Import pipeline",
    "moneybin_import_duration_seconds": "Import pipeline",
    "moneybin_import_errors": "Import pipeline",
    "moneybin_import_batch_size": "Import pipeline",
    "moneybin_inbox_sync": "Import pipeline",
    "moneybin_inbox_sync_duration_seconds": "Import pipeline",
    # Tabular import
    "moneybin_tabular_format_matches": "Tabular import",
    "moneybin_tabular_detection_confidence": "Tabular import",
    "moneybin_tabular_import_batches": "Tabular import",
    "moneybin_ofx_import_batches": "Tabular import",
    "moneybin_ofx_fitid_collision_repaired": "Tabular import",
    "moneybin_pdf_import": "Tabular import",
    "moneybin_pdf_extraction_confidence": "Tabular import",
    "moneybin_pdf_recipe_hit": "Tabular import",
    "moneybin_pdf_replay_guard_failure": "Tabular import",
    "moneybin_pdf_self_heal": "Tabular import",
    "moneybin_pdf_seed_rows": "Tabular import",
    "moneybin_pdf_bridge_egress": "Tabular import",
    "moneybin_pdf_disclosure_consent": "Tabular import",
    "moneybin_pdf_sign_gate": "Tabular import",
    "moneybin_tabular_sign_gate": "Tabular import",
    # MCP elicitation
    "moneybin_mcp_elicitations": "MCP elicitation",
    "moneybin_mcp_sharing_consent": "MCP server",
    # Smart import confirmation
    "moneybin_import_confirmations": "Smart import confirmation",
    "moneybin_import_detection_score": "Smart import confirmation",
    "moneybin_import_self_accept": "Smart import confirmation",
    "moneybin_import_override": "Smart import confirmation",
    "moneybin_import_known_format_reuse": "Smart import confirmation",
    "moneybin_import_revalidation_failure": "Smart import confirmation",
    # SQLMesh transforms
    "moneybin_sqlmesh_run_duration_seconds": "SQLMesh transforms",
    "moneybin_materialized_restate": "SQLMesh transforms",
    # Export delivery
    "moneybin_export_runs": "Export delivery",
    "moneybin_export_duration_seconds": "Export delivery",
    "moneybin_export_receipt_failures": "Export delivery",
    # Deduplication
    "moneybin_dedup_matches": "Deduplication",
    "moneybin_dedup_pairs_scored": "Deduplication",
    "moneybin_dedup_review_pending": "Deduplication",
    "moneybin_dedup_match_confidence": "Deduplication",
    "moneybin_transaction_id_aliases_written": "Deduplication",
    "moneybin_transaction_curation_forwarded": "Deduplication",
    "moneybin_transaction_curation_restored": "Deduplication",
    "moneybin_pending_matches_retired": "Deduplication",
    "moneybin_transfer_retirements": "Deduplication",
    # Transfer detection
    "moneybin_transfer_pairs_scored": "Transfer detection",
    "moneybin_transfer_matches_proposed": "Transfer detection",
    "moneybin_transfer_match_confidence": "Transfer detection",
    # Multi-currency integrity
    "moneybin_fx_accounting_rows": "Multi-currency integrity",
    "moneybin_profile_currencies": "Multi-currency integrity",
    "moneybin_unknown_currency_rows": "Multi-currency integrity",
    "moneybin_net_worth_unpriced_dates": "Multi-currency integrity",
    "moneybin_net_worth_unanchored_accounts": "Multi-currency integrity",
    "moneybin_net_worth_stale_balance_accounts": "Multi-currency integrity",
    # Exchange rates
    "moneybin_fx_rate_rows_written": "Exchange rates",
    "moneybin_fx_rate_resolution": "Exchange rates",
    "moneybin_fx_rate_backfill_pairs": "Exchange rates",
    "moneybin_fx_rate_fetch_duration_seconds": "Exchange rates",
    "moneybin_fx_rate_spine_rows": "Exchange rates",
    # Categorization
    "moneybin_categorization_auto_rate": "Categorization",
    "moneybin_categorization_rules_fired": "Categorization",
    "moneybin_categorize_items": "Categorization",
    "moneybin_categorize_duration_seconds": "Categorization",
    "moneybin_categorize_errors": "Categorization",
    "moneybin_categorize_assist_calls": "Categorization",
    "moneybin_categorize_assist_txns_returned": "Categorization",
    "moneybin_categorize_assist_duration_seconds": "Categorization",
    "moneybin_categorize_match_outcome": "Categorization",
    "moneybin_categorize_write_skipped_precedence": "Categorization",
    "moneybin_categorize_provider_native": "Categorization",
    "moneybin_category_source_mapping_outcomes": "Categorization",
    "moneybin_auto_rule_pattern_downgraded": "Categorization",
    "moneybin_auto_rule_broad_pending": "Categorization",
    "moneybin_auto_rule_broad_accept_blocked": "Categorization",
    "moneybin_auto_rule_unselective_accept_blocked": "Categorization",
    "moneybin_rule_create_unselective_contains_blocked": "Categorization",
    "moneybin_rule_create_conflict_blocked": "Categorization",
    "moneybin_rule_conflicts_pending": "Categorization",
    "moneybin_rule_conflict_resolved": "Categorization",
    "moneybin_categorize_skipped_confidence": "Categorization",
    "moneybin_categorize_apply_post_commit_duration_seconds": "Categorization",
    "moneybin_categorize_apply_post_commit_rows_affected": "Categorization",
    "moneybin_merchant_exemplar_count": "Categorization",
    # Account identity resolution
    "moneybin_account_link_outcomes": "Account identity resolution",
    "moneybin_account_link_review_pending": "Account identity resolution",
    "moneybin_account_link_confidence": "Account identity resolution",
    "moneybin_account_names_written": "Account identity resolution",
    "moneybin_account_references": "Account identity resolution",
    "moneybin_account_ids_reissued": "Account identity resolution",
    "moneybin_account_name_reviews_pending": "Account identity resolution",
    "moneybin_account_link_overlap_ratio": "Account identity resolution",
    "moneybin_account_link_overlap_probes": "Account identity resolution",
    "moneybin_duplicate_account_pairs": "Account identity resolution",
    # Merchant identity resolution
    "moneybin_merchant_link_review_pending": "Merchant identity resolution",
    "moneybin_merchant_link_confidence": "Merchant identity resolution",
    "moneybin_merchant_resolution_outcome": "Merchant identity resolution",
    "moneybin_merchant_link_outcomes": "Merchant identity resolution",
    # Investments
    "moneybin_investment_events_recorded": "Investments",
    "moneybin_investment_source_choice_accounts": "Investments",
    "moneybin_reconciliation_unreconciled_accounts": "Investments",
    "moneybin_security_resolution_outcomes": "Investments",
    # MCP server
    "moneybin_mcp_tool_calls": "MCP server",
    "moneybin_mcp_tool_duration_seconds": "MCP server",
    # Synthetic data
    "moneybin_synthetic_generated_transactions": "Synthetic data",
    "moneybin_synthetic_generation_duration_seconds": "Synthetic data",
    "moneybin_synthetic_reset": "Synthetic data",
    "moneybin_demo_run": "Synthetic data",
    # Database
    "moneybin_db_query_duration_seconds": "Database",
    "moneybin_db_write_lock_timeout": "Database",
    "moneybin_db_checkpoint": "Database",
    # Audit log
    "moneybin_audit_events_emitted": "Audit log",
    "moneybin_app_mutation_audit_emitted": "Audit log",
    "moneybin_audit_undo": "Audit log",
    "moneybin_audit_undo_rows_reversed": "Audit log",
    # Sync
    "moneybin_sync_pull_duration_seconds": "Sync",
    "moneybin_sync_pull_outcomes": "Sync",
    "moneybin_sync_pull_transactions_loaded": "Sync",
    "moneybin_sync_institution_errors": "Sync",
    "moneybin_sync_auth_refresh_outcomes": "Sync",
    "moneybin_sync_connect_outcomes": "Sync",
    "moneybin_sync_ingestion_outcomes": "Sync",
    "moneybin_sync_refresh_outcomes": "Sync",
    "moneybin_sync_partial_scopes": "Sync",
    "moneybin_sync_disconnect_outcomes": "Sync",
    "moneybin_sync_purge_rows_deleted": "Sync",
    "moneybin_sync_server_address_outcomes": "Sync",
    "moneybin_sync_schedule_operations": "Sync",
    "moneybin_sync_schedule_attempts": "Sync",
    # Investments sync
    "moneybin_sync_investments_records_loaded": "Investments sync",
    "moneybin_investment_amount_drift_rows": "Investments sync",
    "moneybin_price_rows_written": "Investments sync",
    "moneybin_price_refresh_duration_seconds": "Investments sync",
    "moneybin_price_refresh_securities": "Investments sync",
    "moneybin_price_resolution_status": "Investments sync",
    "moneybin_price_staleness_days": "Investments sync",
    "moneybin_security_link_outcomes": "Investments sync",
    "moneybin_security_link_decision_outcomes": "Investments sync",
    "moneybin_security_link_review_pending": "Investments sync",
    # User-created reports
    "moneybin_user_report_saves": "User-created reports",
    "moneybin_user_report_runs": "User-created reports",
    "moneybin_user_report_unresolved_columns": "User-created reports",
    "moneybin_user_report_drift_detected": "User-created reports",
    "moneybin_user_report_reclassify": "User-created reports",
    # CLI text rendering
    "moneybin_cli_wide_requested": "CLI text rendering",
    "moneybin_cli_columns_omitted": "CLI text rendering",
    "moneybin_cli_pager_fallback": "CLI text rendering",
    "moneybin_cli_prompt_outcomes": "CLI text rendering",
    "moneybin_cli_stub_invoked": "CLI text rendering",
}
