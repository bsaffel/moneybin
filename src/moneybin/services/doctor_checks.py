"""The doctor's one-query health checks, as data.

Each entry is a query that returns the offending rows. ``DoctorService`` runs
them all the same way, so adding a simple check means adding one entry here. A
check that needs more than a query and a message stays a method on
``DoctorService``. None of these is a SQLMesh audit: an audit attaches to a
model, while these read ``app.*`` tables and must work before the first
transform.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from moneybin.services.account_service import INCLUDE_DECISION_MARKER
from moneybin.tables import (
    ACCOUNT_NAMES,
    ACCOUNT_SETTINGS,
    AUDIT_LOG,
    BUDGETS,
    CATEGORIES,
    CATEGORIZATION_RULES,
    DIM_ACCOUNTS,
    DIM_HOLDINGS,
    FCT_INVESTMENT_TRANSACTIONS,
    FCT_TRANSACTIONS,
    INT_BALANCE_ASSERTIONS_MERGED,
    MATCH_DECISIONS,
    PDF_FORMATS,
    PLAID_SECURITIES,
    PROPOSED_RULES,
    SECURITY_LINKS,
    SECURITY_PRICES,
    STG_PLAID_INVESTMENT_HOLDINGS,
    STG_PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS,
    STG_SECURITY_PRICES,
    TRANSACTION_CATEGORIES,
    TRANSACTION_SPLITS,
)


@dataclass(frozen=True)
class RowCheck:
    """A health check that passes when its query returns no rows."""

    name: str
    #: What the "unavailable" or "could not run" message calls this check.
    subject: str
    #: Interpolates ``TableRef`` constants only; values go in ``params``.
    sql: str
    #: Shown when rows come back; ``{count}`` is how many.
    detail: str
    status: Literal["fail", "warn"] = "fail"
    params: tuple[object, ...] = ()
    #: The first column is an account id, published masked in ``account_ids``; any
    #: other columns stay readable in ``affected_ids``.
    names_accounts: bool = False


APP_ROW_CHECKS: tuple[RowCheck, ...] = (
    # Flag accounts without exactly one current ``app.account_names`` row.
    #
    # Every account is named when it is created, and a refresh names any that
    # an upgrade or an undo left without one.
    RowCheck(
        name="dim_accounts_current_name",
        subject="current-name check",
        sql=f"""
            SELECT a.account_id
            FROM {DIM_ACCOUNTS.full_name} AS a
            LEFT JOIN {ACCOUNT_NAMES.full_name} AS n
              ON n.account_id = a.account_id AND n.is_current
            GROUP BY a.account_id
            HAVING COUNT(n.handle) <> 1
            ORDER BY a.account_id
            """,
        detail=(
            "{count} account(s) do not have exactly one current "
            "name. Run `moneybin refresh` to name them, or `moneybin "
            "accounts set <account> --account-name <name>`."
        ),
        names_accounts=True,
    ),
    # Accounts excluded from net worth by the retired archive cascade, maybe.
    #
    # The pre-V063 cascade forced ``include_in_net_worth = FALSE`` in the same
    # write as ``archived = TRUE``, and its audit image is byte-identical to a
    # caller who archived *and* excluded in one call, so V063 left the flag as
    # stored. Evidence is a pre-V063 archive image (no ``archived_at`` key)
    # that flipped include from TRUE (or absent) to FALSE, since a later
    # archive cannot be the cascade. This names every such account until a
    # later audit row proves a decision: the
    # ``confirms_include_in_net_worth`` marker, or a pre-marker forward write
    # that excluded without archiving, either one not since undone. Reads
    # ``app.*`` directly, not ``core.dim_accounts``, so a fresh ``accounts
    # set`` clears it without a transform. See
    # reports-net-worth-sql-surface.md §Prerequisites.
    RowCheck(
        name="account_archive_intent_ambiguous",
        subject="account settings or audit log",
        sql=f"""
            WITH evidence AS (
                SELECT a.target_id, a.occurred_at, a.rowid AS rid
                FROM {AUDIT_LOG.full_name} AS a
                WHERE a.target_schema = 'app'
                  AND a.target_table = 'account_settings'
                  AND a.action LIKE 'account_settings.set%'
                  -- this write itself flipped include TRUE (or absent) -> FALSE
                  AND (
                      a.before_value IS NULL
                      OR json_extract_string(
                          a.before_value, '$.include_in_net_worth'
                      ) = 'true'
                  )
                  AND json_extract_string(
                      a.after_value, '$.include_in_net_worth'
                  ) = 'false'
                  AND json_extract_string(a.after_value, '$.archived') = 'true'
                  -- pre-V063 image: post-V063 writes always carry the key
                  AND NOT json_exists(a.after_value, '$.archived_at')
            )
            SELECT s.account_id
            FROM {ACCOUNT_SETTINGS.full_name} AS s
            WHERE NOT s.include_in_net_worth
              AND EXISTS (
                  SELECT 1 FROM evidence AS e WHERE e.target_id = s.account_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {AUDIT_LOG.full_name} AS a
                  WHERE a.target_schema = 'app'
                    AND a.target_table = 'account_settings'
                    AND a.target_id = s.account_id
                    AND a.action = 'account_settings.set'
                    AND NOT EXISTS (
                        SELECT 1 FROM {AUDIT_LOG.full_name} AS u
                        WHERE u.undoes_operation_id = a.operation_id
                    )
                    -- a later cascade overwrote the decision; rowid breaks
                    -- occurred_at ties within one transaction, as in V063
                    AND NOT EXISTS (
                        SELECT 1 FROM evidence AS e
                        WHERE e.target_id = s.account_id
                          AND (e.occurred_at, e.rid) > (a.occurred_at, a.rowid)
                    )
                    AND (
                        json_extract_string(a.context_json, ?) = 'true'
                        OR (
                            (
                                a.before_value IS NULL
                                OR json_extract_string(
                                    a.before_value, '$.include_in_net_worth'
                                ) = 'true'
                            )
                            AND json_extract_string(
                                a.after_value, '$.include_in_net_worth'
                            ) = 'false'
                            AND json_extract_string(
                                a.after_value, '$.archived'
                            ) = 'false'
                        )
                    )
              )
            ORDER BY s.account_id
            """,
        params=(f"$.{INCLUDE_DECISION_MARKER}",),
        status="warn",
        detail=(
            "{count} account(s) are left out of net worth by a flag "
            "the retired archive cascade may have written, not one you "
            "chose. Run `moneybin accounts set <account> --include` to "
            "count one, or `--exclude` to confirm it stays out"
        ),
        names_accounts=True,
    ),
    # Flag ``app.pdf_formats`` rows that violate numeric/temporal bounds.
    #
    # Three invariants the schema cannot express as cheap CHECK constraints
    # (``last_used_at >= created_at`` cuts across two columns, and a CHECK
    # on a defaulted INTEGER doesn't catch raw bypass writes that supply an
    # explicit out-of-range value):
    #
    # - ``version >= 1`` — ``save_new`` inserts at 1; ``bump_version`` only
    #   increments. A row at 0 or negative is corruption.
    # - ``times_used >= 0`` — monotonically incremented by ``record_use``.
    #   Negative counts are corruption.
    # - ``last_used_at >= created_at`` when ``last_used_at`` is set —
    #   last-use can never precede creation by the table's own clock.
    RowCheck(
        name="app_pdf_formats_bounds",
        subject="bounds check",
        sql=f"""
            SELECT name
            FROM {PDF_FORMATS.full_name}
            WHERE version < 1
               OR times_used < 0
               OR (last_used_at IS NOT NULL AND last_used_at < created_at)
            ORDER BY name
            """,
        detail=(
            "{count} pdf_formats row(s) violate version/"
            "times_used/timestamp ordering bounds"
        ),
    ),
    # Flag ``proposed_rules.rule_id`` that doesn't resolve in ``categorization_rules``.
    #
    # ``rule_id`` is NULL until a proposal is approved and links to its
    # promoted rule; a non-NULL value that names no existing rule is a
    # dangling FK (V016 replaced the text-keyed linkage with this id). NULL is
    # not a violation — only set-but-unresolved ids are flagged.
    RowCheck(
        name="app_proposed_rules_rule_fk",
        subject="FK check",
        sql=f"""
            SELECT p.proposed_rule_id
            FROM {PROPOSED_RULES.full_name} p
            WHERE p.rule_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM {CATEGORIZATION_RULES.full_name} r
                WHERE r.rule_id = p.rule_id
              )
            ORDER BY p.proposed_rule_id
            """,
        detail=(
            "{count} proposed_rules row(s) reference a "
            "categorization_rules.rule_id that does not exist"
        ),
    ),
    # Flag ``transaction_categories`` rows with no ``core.fct_transactions`` row.
    #
    # ``transaction_id`` is a 1:1 FK to the canonical transaction; a
    # categorization referencing a transaction that no longer exists (e.g. a
    # re-import dropped it) is an orphan. Skipped before the first transform
    # builds ``core.fct_transactions``.
    RowCheck(
        name="app_transaction_categories_fk",
        subject="FK check",
        sql=f"""
            -- Anti-join against a once-materialized id set, NOT a correlated
            -- NOT EXISTS. core.fct_transactions is an expensive view (the full
            -- merge/dedup/categorization pipeline); a correlated subquery
            -- re-evaluates it per app.transaction_categories row — O(N × view) —
            -- which wedges the doctor once this table is populated and the
            -- optimizer can't decorrelate the view.
            SELECT c.transaction_id
            FROM {TRANSACTION_CATEGORIES.full_name} c
            LEFT JOIN (
                SELECT DISTINCT transaction_id FROM {FCT_TRANSACTIONS.full_name}
            ) t ON t.transaction_id = c.transaction_id
            WHERE t.transaction_id IS NULL
            ORDER BY c.transaction_id
            """,
        detail=(
            "{count} transaction_categories row(s) reference a "
            "transaction_id absent from core.fct_transactions"
        ),
    ),
    # Flag ``transaction_splits`` rows with no ``core.fct_transactions`` row.
    #
    # Same anti-join as ``app_transaction_categories_fk``, and it exists for
    # the same reason plus one of its own:
    # ``TransactionSplitsRepo.repoint_transaction`` deliberately leaves an
    # allocation on a superseded id when the surviving transaction is already
    # split, because moving it would publish double the real amount through
    # ``core.fct_transaction_lines``. That refusal is the right call and it is
    # invisible everywhere else — this is where the user is told the splits
    # exist. Skipped before the first transform builds ``core.fct_transactions``.
    RowCheck(
        name="app_transaction_splits_fk",
        subject="FK check",
        sql=f"""
            -- Anti-join against a once-materialized id set, NOT a correlated
            -- NOT EXISTS — core.fct_transactions is an expensive view; see
            -- app_transaction_categories_fk for the full reasoning.
            SELECT s.split_id
            FROM {TRANSACTION_SPLITS.full_name} s
            LEFT JOIN (
                SELECT DISTINCT transaction_id FROM {FCT_TRANSACTIONS.full_name}
            ) t ON t.transaction_id = s.transaction_id
            WHERE t.transaction_id IS NULL
            ORDER BY s.split_id
            """,
        detail=(
            "{count} transaction_splits row(s) reference a "
            "transaction_id absent from core.fct_transactions"
        ),
    ),
    # Flag ``account_settings.account_id`` with no ``core.dim_accounts`` row.
    #
    # ``account_id`` is the NOT-NULL PK and a 1:1 FK to the canonical account;
    # a settings row for an account that no longer exists (e.g. a re-import
    # dropped it) is an orphan. Skipped before the first transform builds
    # ``core.dim_accounts``.
    RowCheck(
        name="app_account_settings_account_fk",
        subject="FK check",
        sql=f"""
            SELECT s.account_id
            FROM {ACCOUNT_SETTINGS.full_name} s
            WHERE NOT EXISTS (
                SELECT 1 FROM {DIM_ACCOUNTS.full_name} a
                WHERE a.account_id = s.account_id
            )
            ORDER BY s.account_id
            """,
        detail=(
            "{count} account_settings row(s) reference an "
            "account_id absent from core.dim_accounts"
        ),
        names_accounts=True,
    ),
    # Flag ``balance_assertions.account_id`` with no ``core.dim_accounts`` row.
    #
    # Reports distinct violating ``account_id`` values (one account may have
    # assertions across many dates). An assertion on a merged account counts
    # under the survivor. Skipped before the first transform.
    RowCheck(
        name="app_balance_assertions_account_fk",
        subject="FK check",
        sql=f"""
            SELECT DISTINCT b.account_id
            FROM {INT_BALANCE_ASSERTIONS_MERGED.full_name} b
            WHERE NOT EXISTS (
                SELECT 1 FROM {DIM_ACCOUNTS.full_name} a
                WHERE a.account_id = b.account_id
            )
            ORDER BY b.account_id
            """,
        detail=(
            "{count} account(s) with balance_assertions reference an "
            "account_id absent from core.dim_accounts"
        ),
        names_accounts=True,
    ),
    # Flag ``budgets.category_id`` that doesn't resolve in ``core.dim_categories``.
    #
    # ``category_id`` is nullable (NULL for orphaned legacy rows from V014's
    # dual-write backfill); NULL is not a violation, so only set-but-unresolved
    # ids are flagged. Skipped before ``core.dim_categories`` exists.
    RowCheck(
        name="app_budgets_category_fk",
        subject="FK check",
        sql=f"""
            SELECT b.budget_id
            FROM {BUDGETS.full_name} b
            WHERE b.category_id IS NOT NULL
              AND NOT EXISTS (
                SELECT 1 FROM {CATEGORIES.full_name} c
                WHERE c.category_id = b.category_id
              )
            ORDER BY b.budget_id
            """,
        detail=(
            "{count} budgets row(s) reference a "
            "category_id absent from core.dim_categories"
        ),
    ),
    # Flag ``match_decisions`` whose account references are absent from ``dim_accounts``.
    #
    # ``match_decisions`` stores *source-native* transaction ids
    # (``source_transaction_id_a``/``_b`` + type + origin), which resolve in the
    # staging layer, not in ``core.fct_transactions`` — so there is no clean
    # transaction FK here (see the spec's Batch D reconciliation note). But
    # ``account_id`` IS the gold account key, and ``account_id_b`` is the
    # transfer counterparty (NULL for dedup); an account referenced by a
    # decision but missing from ``core.dim_accounts`` means a re-import dropped
    # the account while leaving its decisions (orphan). Skipped before the first
    # transform builds ``core.dim_accounts``.
    RowCheck(
        name="app_match_decisions_account_fk",
        subject="FK check",
        sql=f"""
            SELECT m.match_id
            FROM {MATCH_DECISIONS.full_name} m
            WHERE NOT EXISTS (
                    SELECT 1 FROM {DIM_ACCOUNTS.full_name} a
                    WHERE a.account_id = m.account_id
                  )
               OR (m.account_id_b IS NOT NULL AND NOT EXISTS (
                    SELECT 1 FROM {DIM_ACCOUNTS.full_name} a
                    WHERE a.account_id = m.account_id_b
                  ))
            ORDER BY m.match_id
            """,
        detail=(
            "{count} match_decisions row(s) reference an "
            "account_id absent from core.dim_accounts"
        ),
    ),
)

INVESTMENT_ROW_CHECKS: tuple[RowCheck, ...] = (
    # Legs recorded in the ledger but stripped of lot-affecting quantity.
    #
    # Staging maps three families of ``provider_subtype`` to
    # ``type = 'other'`` with ``ledger_quantity`` forced to NULL: short
    # legs (``buy to cover``/``sell short``), option legs
    # (``assignment``/``exercise``/``expire``), and catch-all events
    # (``adjustment``/``loan payment``/``rebalance``) —
    # ``stg_plaid__investment_transactions.sql``'s own comment groups all
    # three under "never carry a ledger quantity." All of them carry
    # ``ledger_include = TRUE`` and ``review_reason = NULL`` (not staging
    # rejects), so this check is the only place they surface; it keys on
    # ``provider_subtype`` for exactly that reason. The risk is not
    # theoretical for the option-leg family: an ``assignment`` that
    # exercises away a covered-call position disposes of real shares, but
    # with no ledger quantity to consume, the held lot never closes — a
    # phantom position that overstates net worth until reconciled.
    #
    # Matched on ``LOWER(provider_subtype)`` because staging classifies on
    # ``LOWER(COALESCE(subtype, ''))`` while preserving the provider's raw
    # casing in ``provider_subtype``: a case-sensitive list here would miss
    # an ``'Assignment'`` that staging still routed to NULL-quantity
    # ``other``, and the check would report ``pass`` on exactly the row it
    # exists to surface. Normalize identically on both sides. Reads the
    # ledger, which already excludes rows an account's investment source
    # choice leaves out.
    RowCheck(
        name="investment_unmodeled_legs",
        subject="ledger",
        sql=f"""
            SELECT investment_transaction_id
            FROM {FCT_INVESTMENT_TRANSACTIONS.full_name}
            WHERE LOWER(provider_subtype) IN (
                'buy to cover', 'sell short',
                'assignment', 'exercise', 'expire',
                'adjustment', 'loan payment', 'rebalance'
            )
            ORDER BY investment_transaction_id
            """,
        status="warn",
        detail=(
            "{count} leg(s) recorded but kept out of the "
            "long-only lot engine — short positions, option "
            "assignment/exercise/expiration, and other catch-all "
            "events (adjustment/loan payment/rebalance) carry no "
            "lot-affecting quantity; if one of these disposed of "
            "shares (e.g. a covered call exercised away), the "
            "position may never close in MoneyBin — cross-check "
            "against your broker statement and track it outside "
            "MoneyBin until short/option accounting ships"
        ),
    ),
    # Engine-derived held lots diverging from the broker's newest snapshot.
    #
    # ``core.dim_holdings`` is ``positions LEFT JOIN provider_reported`` — a
    # broker-reported position MoneyBin has no lot for produces no row at
    # all here (the more dangerous direction; not this check's job — see
    # ``prep.stg_plaid__investment_holdings`` for that). This check only
    # catches divergence on positions MoneyBin DOES hold a lot for.
    #
    # The cost-basis leg is gated on ``provider_reported_cost_basis IS NOT
    # NULL``, mirroring the quantity leg's own ``provider_reported_quantity
    # IS NOT NULL`` gate above: the raw DDL declares ``cost_basis``
    # nullable and brokers routinely omit it, so ``COALESCE(..., 0)`` on
    # that column alone would read "the broker didn't say" as "the broker
    # says $0" and fire on every quantity-matched position whose
    # connection doesn't report basis. The tolerance itself is relative,
    # not a flat cent: ``GREATEST(0.01, 1bp of the reported basis)`` so
    # many small DRIP/reinvest lots accumulating sub-cent rounding on a
    # large position don't cross a fixed absolute floor.
    RowCheck(
        name="investment_holdings_divergence",
        subject="dim_holdings",
        sql=f"""
            SELECT account_id, security_id
            FROM {DIM_HOLDINGS.full_name}
            WHERE provider_reported_quantity IS NOT NULL
              AND (
                quantity <> provider_reported_quantity
                OR (
                  provider_reported_cost_basis IS NOT NULL
                  AND ABS(
                    COALESCE(cost_basis, 0) - provider_reported_cost_basis
                  ) > GREATEST(0.01, ABS(provider_reported_cost_basis) * 0.0001)
                )
              )
            ORDER BY account_id, security_id
            """,
        status="warn",
        detail=(
            "{count} position(s) where engine-derived held lots "
            "diverge from the broker snapshot (method mismatch or "
            "pre-window sell) — the broker snapshot is authoritative "
            "for the held position; MoneyBin's quantity/cost_basis for "
            "these should not be trusted until the divergence clears"
        ),
        names_accounts=True,
    ),
    # One provider security, bound to two different canonical securities.
    #
    # A Plaid security row carries several refs (its plaid_security_id plus an
    # institution ref per institution holding it). They describe ONE instrument,
    # so they must resolve to one security. When they don't, MoneyBin is holding
    # the same instrument as two — its lots and gains are split across both, and
    # every report understates each.
    #
    # The resolver refuses to repoint either binding on its own: a repoint is a
    # reviewed merge, never a sync-time side effect, and rewriting the wrong one
    # fuses two real instruments' tax lots irreversibly. So it logs and moves on
    # — which made the conflict invisible to everyone not reading server logs.
    # This is that missing surface.
    #
    # Deliberately NOT filed into the security-link review queue: accepting such
    # a decision merges the bound security away, and that path refuses a
    # user-authored row outright — it would enqueue a decision the user cannot
    # action. The conflict needs a human to decide which security is real, so
    # report it and name both.
    RowCheck(
        name="investment_conflicting_security_refs",
        subject="security links",
        sql=f"""
            WITH provider_refs AS (
                SELECT security_id AS provider_key,
                       'plaid_security_id' AS ref_kind,
                       security_id AS ref_value
                FROM {PLAID_SECURITIES.full_name}
                UNION
                SELECT security_id,
                       'institution_security_id',
                       institution_id || ':' || institution_security_id
                FROM {PLAID_SECURITIES.full_name}
                WHERE institution_id IS NOT NULL
                  AND institution_security_id IS NOT NULL
            )
            SELECT r.provider_key
            FROM provider_refs AS r
            JOIN {SECURITY_LINKS.full_name} AS l
              ON l.ref_kind = r.ref_kind
             AND l.ref_value = r.ref_value
             AND l.source_type = 'plaid'
             AND l.status = 'accepted'
            GROUP BY r.provider_key
            HAVING COUNT(DISTINCT l.security_id) > 1
            ORDER BY r.provider_key
            """,
        status="warn",
        detail=(
            "{count} provider security row(s) have refs bound to more "
            "than one canonical security — the same instrument is held as "
            "two, so its lots and gains are split across both and each is "
            "understated; decide which security is real and merge the "
            "other away"
        ),
    ),
    # Broker-reported positions with no matching ``core.dim_holdings`` row.
    #
    # ``core.dim_holdings`` is ``positions LEFT JOIN provider_reported`` — a
    # position the broker's newest snapshot reports that MoneyBin has no
    # open lot for produces NO row there at all (unlike a divergence, which
    # at least produces a row to compare). That makes this the more
    # dangerous direction: a position the user may hold without MoneyBin
    # knowing it, caused by an unbound security, a declined opening-lot
    # bootstrap, or a holdings snapshot that landed before its
    # transactions. Checked directly against the staging view — the only
    # place this direction is visible — scoped to each item's newest
    # snapshot (mirrors ``dim_holdings.sql``'s own scoping) so a position
    # the broker has since stopped reporting (sold, disconnected) is not
    # flagged as a live gap. A known zero alone is a closed position.
    # This check requires positive evidence of shares held. Opening-lot
    # review handles unknown quantities, shorts, splits, and unreconciled
    # share activity at the first snapshot.
    RowCheck(
        name="investment_unreported_holdings",
        subject="holdings staging/core view",
        sql=f"""
            SELECT DISTINCT h.account_id,
                   COALESCE(h.security_id, h.source_security_key) AS security_key
            FROM {STG_PLAID_INVESTMENT_HOLDINGS.full_name} AS h
            JOIN {STG_PLAID_INVESTMENT_HOLDINGS_SNAPSHOTS.full_name} AS ns
              ON ns.source_file = h.source_file
              AND ns.source_origin = h.source_origin
              AND ns.is_newest
            LEFT JOIN {DIM_HOLDINGS.full_name} AS d
              ON d.account_id = h.account_id AND d.security_id = h.security_id
            WHERE d.account_id IS NULL
              AND COALESCE(h.quantity, 0) > 0
            ORDER BY h.account_id, security_key
            """,
        status="warn",
        detail=(
            "{count} position(s) the broker's newest snapshot "
            "reports holding that MoneyBin has no open lot for at all "
            "— you may hold this position without MoneyBin knowing it "
            "(an unresolved security, a declined opening-lot "
            "bootstrap, or a snapshot that arrived before its "
            "transactions); cross-check against your broker statement "
            "and resolve any pending securities via "
            "`moneybin investments securities links pending`"
        ),
        names_accounts=True,
    ),
    # Open lots the broker once reported but its newest snapshot no longer does.
    #
    # The mirror image of ``investment_unreported_holdings``, and the more
    # dangerous direction: MoneyBin claiming a position the broker's current
    # data disagrees with OVERSTATES net worth, rather than understating it.
    # ``core.dim_holdings.provider_reported_quantity`` is already NULL exactly
    # when the broker's newest snapshot omits a position MoneyBin holds a lot for
    # (``dim_holdings.sql`` — "that NULL is itself the signal"); this check reads
    # it, scoped to phantoms.
    #
    # Scoped to positions the broker ONCE reported — ``ever_reported_positions``,
    # the same position-level gate ``dim_holdings.sql`` withholds on. A position
    # that never appears in any holdings snapshot is a manual holding, not a
    # phantom, and flagging it would tell the user their share count is wrong when
    # it is not — the false alarm this scope exists to avoid. "The broker stopped
    # reporting this" is only meaningful for a position it once reported, and a
    # holdings row exists only for a broker-covered account, so this one gate
    # subsumes the older account-level coverage scope.
    #
    # A row surfaced here is a lot the ledger never closed against a once-reported
    # position: an option assignment/exercise mapped to ``other`` with no ledger
    # quantity (see ``investment_unmodeled_legs``), an early sale the ledger
    # never recorded, or a lot the engine otherwise failed to close.
    #
    # Known limitation: a Plaid security id that churned across a corporate action
    # — old id bound and reported, new id unbound — still resolves to the same
    # canonical id and surfaces here; that case wants the new id bound, not a
    # reconciliation. Matches ``dim_holdings.sql``'s ``ever_reported_positions``.
    RowCheck(
        name="investment_phantom_holdings",
        subject="holdings staging/core view",
        sql=f"""
            WITH ever_reported_positions AS (
                SELECT DISTINCT account_id, security_id
                FROM {STG_PLAID_INVESTMENT_HOLDINGS.full_name}
                WHERE NOT security_id IS NULL
            )
            SELECT d.account_id, d.security_id
            FROM {DIM_HOLDINGS.full_name} AS d
            JOIN ever_reported_positions AS erp
              ON erp.account_id = d.account_id
              AND erp.security_id = d.security_id
            WHERE d.provider_reported_quantity IS NULL
            ORDER BY d.account_id, d.security_id
            """,
        status="warn",
        detail=(
            "{count} position(s) MoneyBin holds an open lot for "
            "that the broker's newest (live) snapshot no longer "
            "reports for the account — you likely do NOT hold this "
            "position (an option assignment/exercise, an early sale "
            "the ledger never recorded, or a lot the engine failed "
            "to close); this overstates net worth until reconciled "
            "— cross-check against your broker statement and record "
            "the missing disposal"
        ),
        names_accounts=True,
    ),
    # Open positions carrying no usable price on the current valuation date.
    #
    # ``valuation_status`` already records this per position, but only where
    # someone is already looking at that position — nothing surfaces it in the
    # place users go to ask "is anything wrong with my data?". A position whose
    # feed key never bound simply reads blank forever.
    #
    # Scoped to ``unpriced`` alone. ``withheld`` also publishes no value, but
    # its remedy is reconciling a share count — not adding a price source —
    # and routing it here would send the user to fix something that was never
    # broken. Mixed-source accounts publish a priced figure marked
    # unreconciled. ``carried_forward`` has a usable price whose age the
    # staleness surface carries.
    #
    # Reported per security rather than per position: the remedy — bind a feed
    # key or record a mark — applies to the security, so one holding in three
    # accounts is one piece of work, not three.
    RowCheck(
        name="investment_unpriced_holdings",
        subject="holdings view",
        sql=f"""
            SELECT DISTINCT security_id
            FROM {DIM_HOLDINGS.full_name}
            WHERE valuation_status = 'unpriced'
            ORDER BY security_id
            """,
        status="warn",
        detail=(
            "{count} held security(s) have no usable price, so "
            "their positions report no market value at all and are "
            "absent from every total that sums one — no provider "
            "covers them, or their feed key never bound; run "
            "`moneybin investments prices pull` and review anything it "
            "queues, or record a valuation with "
            "`moneybin investments prices set`"
        ),
    ),
    # Price rows whose ``source_type`` the staging view cannot resolve.
    #
    # ``prep.stg_security_prices`` takes each ``source_type``'s ``ref_kind``
    # from ``seeds.price_source_map``, then INNER JOINs on the result. A source
    # absent from that registry — or carrying no ``ref_kind`` — matches
    # nothing, and the join drops the row silently and permanently: unlike an
    # unresolved binding, no number of later accepted bindings will ever
    # surface it, because the failure is in the registry rather than the
    # binding. C.2 shipped a writer one commit ahead of its mapping and every
    # row it wrote in between was discarded this way, which is why this check
    # exists. Declaring a source now declares both halves at once, so this
    # covers the rows already written and a registry row someone deletes.
    #
    # The accepted-binding join is what separates the two conditions without
    # parsing the model's SQL. A row reaching this query already has an
    # accepted binding whose ``source_type`` and ``ref_value`` match the
    # staging join exactly, so ``ref_kind`` is the only remaining condition
    # that can be failing. Without that clause the check would fire on every
    # ordinary first pull, since the Plaid extractor writes prices during
    # ingestion, before the resolver has minted a canonical security.
    #
    # The staging test asks whether the SOURCE stages at all, not whether this
    # row did. An unmapped ``source_type`` is a property of the registry, so it
    # costs the source every row it will ever write. Correlating row-by-row
    # instead read a second, unrelated exclusion as the same failure:
    # ``prep.stg_security_prices`` also bounds each key to the interval its
    # current link owns, so a close predating a key's handover to a new owner
    # — or postdating an automatic retirement — is absent from staging by
    # design, and the row-wise form reported its source as unmapped when the
    # registry row exists and is correct. What that costs: a mapped source whose
    # entire staging output is empty for some other reason still reports here.
    RowCheck(
        name="investment_unmapped_price_source",
        subject="price staging view",
        sql=f"""
            SELECT DISTINCT p.source_type
            FROM {SECURITY_PRICES.full_name} AS p
            JOIN {SECURITY_LINKS.full_name} AS l
              ON l.status = 'accepted'
              AND l.source_type = p.source_type
              AND l.ref_value = p.provider_security_key
            WHERE NOT EXISTS (
                SELECT 1
                FROM {STG_SECURITY_PRICES.full_name} AS s
                WHERE s.source_type = p.source_type
            )
            ORDER BY p.source_type
            """,
        status="warn",
        detail=(
            "{count} price source(s) write rows that resolve to "
            "nothing: their securities are bound, but "
            "prep.stg_security_prices has no ref_kind mapping for the "
            "source, so every observation is discarded and no holding "
            "is valued from it — this cannot be fixed by accepting "
            "bindings and needs the source given a ref_kind in the "
            "seeds.price_source_map registry"
        ),
    ),
)
