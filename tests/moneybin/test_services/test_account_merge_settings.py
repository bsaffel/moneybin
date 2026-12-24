"""An accepted account merge carries the absorbed account's settings onto the survivor.

Rule under test: the surviving account wins, the duplicate fills gaps. Nine
fields move under it; ``archived``, ``archived_at`` and ``include_in_net_worth``
never do. Values are synthetic throughout.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock

import pytest
from pytest_mock import MockerFixture

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.mcp.tools import accounts as mcp_accounts
from moneybin.orchestration.refresh import RefreshResult
from moneybin.protocol.write_contracts import (
    AccountLinkDecisionRequest,
    IdentityDecisionRequest,
)
from moneybin.repositories.account_link_decisions_repo import AccountLinkDecisionsRepo
from moneybin.repositories.account_links_repo import AccountLinksRepo
from moneybin.repositories.account_settings_repo import AccountSettingsRepo
from moneybin.services.account_links_service import (
    AccountLinksService,
    plan_settings_reconciliation,
)
from moneybin.services.identity_confirmation import identity_confirm_message
from moneybin.services.mutation_context import operation
from moneybin.services.review_decisions_service import ReviewDecisionsService
from moneybin.services.undo_service import UndoService
from tests.moneybin.db_helpers import create_core_tables, link_dim_accounts

_ABSORBED = "absorbed_acct"
_SURVIVOR = "survivor_acct"
_DECISION = "merge_dec_001"


@pytest.fixture(autouse=True)
def rematch(mocker: MockerFixture) -> MagicMock:
    """Stand in for the post-merge match + transform; the mechanics are the claim."""
    return mocker.patch(
        "moneybin.orchestration.refresh.refresh",
        return_value=RefreshResult(applied=True, duration_seconds=0.0),
    )


@pytest.fixture(autouse=True)
def restate(mocker: MockerFixture) -> MagicMock:
    """Catch any separate post-merge restate; the rematch's transform is the rebuild."""
    return mocker.patch("moneybin.services.restate.restate_after_write")


def _assert_rebuilt_by_the_rematch_alone(
    db: Database, rematch: MagicMock, restate: MagicMock
) -> None:
    rematch.assert_called_once_with(db, steps=["match", "transform"], actor="cli")
    restate.assert_not_called()


@pytest.fixture()
def svc(db: Database) -> AccountLinksService:
    create_core_tables(db)
    for account_id in (_ABSORBED, _SURVIVOR):
        db.execute(
            "INSERT INTO core.dim_accounts (account_id, account_name, source_type) "
            "VALUES (?, ?, 'csv')",
            [account_id, account_id],
        )
    AccountLinksRepo(db).insert(
        link_id="link_absorbed",
        account_id=_ABSORBED,
        ref_kind="source_native",
        ref_value="native-ref-absorbed",
        source_type="csv",
        source_origin="bank_a",
        decided_by="auto",
        actor="system",
        status="accepted",
    )
    link_dim_accounts(db, _SURVIVOR)
    AccountLinkDecisionsRepo(db).insert(
        decision_id=_DECISION,
        provisional_account_id=_ABSORBED,
        candidate_account_id=_SURVIVOR,
        confidence_score=0.9,
        match_signals={"signal": "institution_last4", "value": "***"},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    return AccountLinksService(db, actor="cli")


def _put(db: Database, account_id: str, **fields: Any) -> None:
    """Write a settings row through the repo (defaults: nothing set, active)."""
    values: dict[str, Any] = {
        "official_name": None,
        "last_four": None,
        "account_subtype": None,
        "holder_category": None,
        "currency_code": None,
        "credit_limit": None,
        "archived": False,
        "archived_at": None,
        "include_in_net_worth": True,
        "default_cost_basis_method": None,
        "investment_source_type": None,
        "investment_source_type_changed_at": None,
        "archived_changed_at": None,
        "currency_code_changed_at": None,
        "default_cost_basis_method_changed_at": None,
    }
    values.update(fields)
    AccountSettingsRepo(db).set(account_id=account_id, actor="cli", **values)


def _row(db: Database, account_id: str) -> dict[str, Any] | None:
    return AccountSettingsRepo(db).load(account_id)


def _settings_audit_rows(db: Database, account_id: str) -> int:
    row = db.execute(
        "SELECT COUNT(*) FROM app.audit_log "
        "WHERE action = 'account_settings.set' AND target_id = ?",
        [account_id],
    ).fetchone()
    assert row is not None
    return int(row[0])


_ABSORBED_VALUES: dict[str, Any] = {
    "official_name": "Synthetic Savings Plus",
    "last_four": "1111",
    "account_subtype": "savings",
    "holder_category": "joint",
    "currency_code": "EUR",
    "credit_limit": Decimal("2500.00"),
    "default_cost_basis_method": "hifo",
    "investment_source_type": "manual",
}


def test_a_survivor_with_no_settings_row_receives_every_mergeable_field(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _ABSORBED, **_ABSORBED_VALUES)
    assert _row(db, _SURVIVOR) is None

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert {k: row[k] for k in _ABSORBED_VALUES} == _ABSORBED_VALUES
    # What does not move takes the table's defaults.
    assert (row["archived"], row["archived_at"], row["include_in_net_worth"]) == (
        False,
        None,
        True,
    )


def test_a_value_only_the_survivor_has_is_kept(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking", credit_limit=Decimal("900"))
    _put(db, _ABSORBED, last_four="2222")

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert row["official_name"] == "Household Checking"
    assert row["credit_limit"] == Decimal("900.00")
    assert row["last_four"] == "2222"


def test_on_a_conflict_the_survivor_keeps_its_own_and_other_gaps_still_fill(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking", currency_code="USD")
    _put(
        db,
        _ABSORBED,
        official_name="Vacation Fund",
        currency_code="EUR",
        holder_category="business",
    )

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert (row["official_name"], row["currency_code"]) == ("Household Checking", "USD")
    assert row["holder_category"] == "business"


def test_archived_and_excluded_flags_stay_behind(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking")
    _put(
        db,
        _ABSORBED,
        account_subtype="checking",
        archived=True,
        archived_at=date(2026, 3, 1),
        include_in_net_worth=False,
    )

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert row["account_subtype"] == "checking"
    assert (row["archived"], row["archived_at"], row["include_in_net_worth"]) == (
        False,
        None,
        True,
    )


def test_a_survivors_own_archive_state_survives_the_merge(
    svc: AccountLinksService, db: Database
) -> None:
    _put(
        db,
        _SURVIVOR,
        archived=True,
        archived_at=date(2026, 2, 1),
        include_in_net_worth=False,
    )
    _put(db, _ABSORBED, official_name="Synthetic Checking")

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert (row["archived"], row["archived_at"], row["include_in_net_worth"]) == (
        True,
        date(2026, 2, 1),
        False,
    )


def test_the_absorbed_row_is_left_untouched(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _ABSORBED, **_ABSORBED_VALUES)
    before = _row(db, _ABSORBED)

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    assert _row(db, _ABSORBED) == before


_STAMPS = {
    "investment_source_type": "investment_source_type_changed_at",
    "currency_code": "currency_code_changed_at",
    "default_cost_basis_method": "default_cost_basis_method_changed_at",
}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("investment_source_type", "manual"),
        ("currency_code", "EUR"),
        ("default_cost_basis_method", "hifo"),
    ],
)
def test_a_moved_ledger_setting_is_stamped_and_rebuilt_by_the_rematch(
    svc: AccountLinksService,
    db: Database,
    rematch: MagicMock,
    restate: MagicMock,
    field: str,
    value: str,
) -> None:
    """The rematch's transform rebuilds every model, so no separate restate runs."""
    _put(db, _ABSORBED, **{field: value})
    began = db.execute("SELECT NOW()::TIMESTAMPTZ").fetchone()[0]  # type: ignore[index]  # NOW() always returns a row

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert row[field] == value
    assert isinstance(row[_STAMPS[field]], datetime)
    assert row[_STAMPS[field]] >= began
    unmoved = set(_STAMPS) - {field}
    assert all(row[_STAMPS[other]] is None for other in unmoved)
    _assert_rebuilt_by_the_rematch_alone(db, rematch, restate)


def test_a_label_only_move_stamps_nothing(
    svc: AccountLinksService, db: Database, rematch: MagicMock, restate: MagicMock
) -> None:
    _put(db, _ABSORBED, official_name="Vacation Fund")

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert all(row[stamp] is None for stamp in _STAMPS.values())
    _assert_rebuilt_by_the_rematch_alone(db, rematch, restate)


def test_the_batched_path_leaves_the_rebuild_to_its_callers_rematch(
    svc: AccountLinksService, db: Database, rematch: MagicMock, restate: MagicMock
) -> None:
    """Under ``in_outer_txn`` the caller owns the post-commit re-match."""
    _put(db, _ABSORBED, investment_source_type="manual")

    db.begin()
    svc.set(_DECISION, target_account_id=_SURVIVOR, in_outer_txn=True)
    db.commit()
    rematch.assert_not_called()

    svc.rematch_after_merge()

    _assert_rebuilt_by_the_rematch_alone(db, rematch, restate)


def test_a_rolled_back_merge_moves_nothing_and_rebuilds_nothing(
    svc: AccountLinksService, db: Database, rematch: MagicMock, restate: MagicMock
) -> None:
    _put(db, _ABSORBED, investment_source_type="manual")

    def refuse(_impact: Any) -> None:
        raise RuntimeError("refused")

    with pytest.raises(RuntimeError):
        svc.set(_DECISION, target_account_id=_SURVIVOR, verify_accept=refuse)

    assert _row(db, _SURVIVOR) is None
    rematch.assert_not_called()
    restate.assert_not_called()


def test_nothing_to_move_writes_no_settings_audit_row(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking")
    _put(db, _ABSORBED, official_name="Household Checking", archived=True)
    survivor_before = _settings_audit_rows(db, _SURVIVOR)

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    assert _settings_audit_rows(db, _SURVIVOR) == survivor_before
    assert _row(db, _SURVIVOR) is not None
    assert _row(db, _SURVIVOR)["archived"] is False  # pyright: ignore[reportOptionalSubscript]  # asserted present above


def test_an_absorbed_account_with_no_settings_creates_no_survivor_row(
    svc: AccountLinksService, db: Database
) -> None:
    svc.set(_DECISION, target_account_id=_SURVIVOR)

    assert _row(db, _SURVIVOR) is None
    assert _settings_audit_rows(db, _SURVIVOR) == 0


def test_accept_impact_reports_what_moves_and_what_the_survivor_keeps(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking", currency_code="USD")
    _put(
        db,
        _ABSORBED,
        official_name="Vacation Fund",
        currency_code="EUR",
        credit_limit=Decimal("500"),
        holder_category="joint",
        archived=True,
    )

    impact = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)

    assert impact.settings_moved == ("credit_limit", "holder_category")
    assert impact.settings_kept == ("currency_code", "official_name")


def test_the_prompt_names_fields_and_never_values(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking")
    _put(
        db,
        _ABSORBED,
        official_name="Vacation Fund",
        currency_code="EUR",
        credit_limit=Decimal("500"),
    )

    facts = svc.merge_facts(
        absorbed_account_id=_ABSORBED, survivor_account_id=_SURVIVOR
    )
    cli = identity_confirm_message(
        {"accounts": 2}, surface="cli", merges=[facts], kinds=["account_link"]
    )
    mcp = identity_confirm_message(
        {"accounts": 2}, surface="mcp", merges=[facts], kinds=["account_link"]
    )

    expected = (
        "The surviving account takes the absorbed account's credit limit and "
        "currency, which it has not set. It keeps its own official name where the "
        "two differ. Archived and net-worth settings are never moved."
    )
    assert expected in cli
    assert expected in mcp
    for value in ("Vacation Fund", "EUR", "500", "Household Checking"):
        assert value not in expected


def test_the_prompt_is_silent_when_no_settings_are_in_play(
    svc: AccountLinksService,
) -> None:
    facts = svc.merge_facts(
        absorbed_account_id=_ABSORBED, survivor_account_id=_SURVIVOR
    )

    message = identity_confirm_message(
        {"accounts": 2}, surface="cli", merges=[facts], kinds=["account_link"]
    )

    assert "settings" not in message


def test_the_mcp_grant_binds_the_planned_settings_moves(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _ABSORBED, official_name="Vacation Fund")
    before = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)
    binding_before = mcp_accounts._account_link_binding(  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
        decision_id=_DECISION,
        target_account_id=_SURVIVOR,
        keep_name="survivor",
        impact=before,
    )

    _put(db, _ABSORBED, official_name="Vacation Fund", credit_limit=Decimal("500"))
    after = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)
    binding_after = mcp_accounts._account_link_binding(  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
        decision_id=_DECISION,
        target_account_id=_SURVIVOR,
        keep_name="survivor",
        impact=after,
    )

    assert binding_before.arguments["settings_moved"] == ["official_name"]
    assert binding_after.arguments["settings_moved"] == [
        "credit_limit",
        "official_name",
    ]
    assert binding_before != binding_after


def test_the_plan_is_deterministic_and_ignores_blank_text() -> None:
    plan = plan_settings_reconciliation(
        {
            "official_name": "Vacation Fund",
            "account_subtype": "  ",
            "last_four": "1111",
        },
        {"official_name": "", "last_four": "2222"},
    )

    assert plan.moved == ("official_name",)
    assert plan.kept == ("last_four",)


def test_undo_restores_both_rows_without_moving_updated_at_back(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _SURVIVOR, official_name="Household Checking")
    _put(
        db,
        _ABSORBED,
        official_name="Vacation Fund",
        investment_source_type="manual",
        currency_code="EUR",
    )
    absorbed_before = _row(db, _ABSORBED)
    survivor_before = _row(db, _SURVIVOR)
    assert survivor_before is not None
    assert absorbed_before is not None

    with operation() as op:
        svc.set(_DECISION, target_account_id=_SURVIVOR)
    merged = _row(db, _SURVIVOR)
    assert merged is not None
    assert merged["investment_source_type"] == "manual"

    UndoService(db).undo(op, actor="cli")

    survivor_after = _row(db, _SURVIVOR)
    assert survivor_after is not None
    assert _row(db, _ABSORBED) == absorbed_before
    # Every captured column returns to its pre-merge value. The change times of
    # the moved ledger settings are the exception: undoing a change advances
    # its change time (so re-entering ledger rows are never rewound).
    advanced = ("investment_source_type_changed_at", "currency_code_changed_at")
    unchanged = {k: v for k, v in survivor_before.items() if k not in advanced}
    assert {k: survivor_after[k] for k in unchanged} == unchanged
    assert survivor_after["investment_source_type"] is None
    assert survivor_after["currency_code"] is None
    for stamp in advanced:
        assert survivor_after[stamp] >= merged[stamp]
    # The row's own updated_at is restored with the rest of the image; the
    # watermark that must not rewind is the change time, which dim_accounts
    # and the ledger fold in (asserted above).
    assert survivor_after["updated_at"] == survivor_before["updated_at"]


def test_undo_of_a_merge_that_created_a_survivor_row_holding_a_source_resets_it(
    svc: AccountLinksService, db: Database
) -> None:
    """The row carries a change time, so undo resets it to defaults, not deletes."""
    _put(db, _ABSORBED, investment_source_type="manual", official_name="Vacation Fund")
    absorbed_before = _row(db, _ABSORBED)
    with operation() as op:
        svc.set(_DECISION, target_account_id=_SURVIVOR)
    merged = _row(db, _SURVIVOR)
    assert merged is not None

    UndoService(db).undo(op, actor="cli")

    survivor = _row(db, _SURVIVOR)
    assert survivor is not None
    assert survivor["investment_source_type"] is None
    assert survivor["official_name"] is None
    assert (survivor["archived"], survivor["include_in_net_worth"]) == (False, True)
    assert (
        survivor["investment_source_type_changed_at"]
        > (merged["investment_source_type_changed_at"])
    )
    assert _row(db, _ABSORBED) == absorbed_before
    assert _decision_status(db, _DECISION) == "pending"


def test_undo_of_a_merge_that_created_a_survivor_row_without_a_source_deletes_it(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _ABSORBED, official_name="Vacation Fund")
    with operation() as op:
        svc.set(_DECISION, target_account_id=_SURVIVOR)
    assert _row(db, _SURVIVOR) is not None

    UndoService(db).undo(op, actor="cli")

    assert _row(db, _SURVIVOR) is None
    assert _decision_status(db, _DECISION) == "pending"


def _decision_status(db: Database, decision_id: str) -> str | None:
    row = db.execute(
        "SELECT status FROM app.account_link_decisions WHERE decision_id = ?",
        [decision_id],
    ).fetchone()
    return row[0] if row else None


def test_a_batch_plans_each_merge_against_the_survivor_the_earlier_ones_leave(
    svc: AccountLinksService, db: Database
) -> None:
    """Two duplicates into one survivor: the first fills the gap, the second is kept."""
    second = "absorbed_two"
    db.execute(
        "INSERT INTO core.dim_accounts (account_id, account_name, source_type) "
        "VALUES (?, ?, 'csv')",
        [second, second],
    )
    AccountLinksRepo(db).insert(
        link_id="link_absorbed_two",
        account_id=second,
        ref_kind="source_native",
        ref_value="native-ref-two",
        source_type="csv",
        source_origin="bank_b",
        decided_by="auto",
        actor="system",
        status="accepted",
    )
    AccountLinkDecisionsRepo(db).insert(
        decision_id="merge_dec_002",
        provisional_account_id=second,
        candidate_account_id=_SURVIVOR,
        confidence_score=0.9,
        match_signals={"signal": "institution_last4", "value": "***"},
        decided_by="auto",
        actor="system",
        status="pending",
    )
    _put(db, _ABSORBED, official_name="First Name", holder_category="joint")
    _put(db, second, official_name="Second Name", credit_limit=Decimal("700"))
    requests: list[IdentityDecisionRequest] = [
        AccountLinkDecisionRequest(
            kind="account_link",
            decision_id=decision_id,
            decision="accept",
            target_id=_SURVIVOR,
        )
        for decision_id in (_DECISION, "merge_dec_002")
    ]
    reviews = ReviewDecisionsService(db, actor="cli")

    plan = reviews.plan_identity(requests)

    first, later = plan.items
    assert (first.settings_moved, first.settings_kept) == (
        ("holder_category", "official_name"),
        (),
    )
    assert (later.settings_moved, later.settings_kept) == (
        ("credit_limit",),
        ("official_name",),
    )

    reviews.apply_identity(requests, verify=lambda _plan: None)

    survivor = _row(db, _SURVIVOR)
    assert survivor is not None
    assert survivor["official_name"] == "First Name"
    assert survivor["holder_category"] == "joint"
    assert survivor["credit_limit"] == Decimal("700.00")


# -- A moved value edited while the confirmation is open ----------------------
# credit_limit stays "moved" across the edit, so only a bound revision of the
# settings rows can see it. Each test approves, edits, and expects the surface's
# own mismatch refusal with nothing written to the survivor.


def _edit_absorbed_limit_after_preview(db: Database) -> None:
    _put(db, _ABSORBED, credit_limit=Decimal("500"))


def _edit_absorbed_limit_during_confirmation(db: Database) -> None:
    _put(db, _ABSORBED, credit_limit=Decimal("5000"))


def test_the_revision_moves_when_a_moved_value_changes_but_the_names_do_not(
    svc: AccountLinksService, db: Database
) -> None:
    _edit_absorbed_limit_after_preview(db)
    before = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)

    _edit_absorbed_limit_during_confirmation(db)
    after = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)

    assert before.settings_moved == after.settings_moved == ("credit_limit",)
    assert before.settings_revision != after.settings_revision
    assert [account for account, _ in after.settings_revision] == sorted([
        _ABSORBED,
        _SURVIVOR,
    ])
    assert dict(after.settings_revision)[_SURVIVOR] is None


def test_the_mcp_grant_refuses_a_moved_value_edited_after_approval(
    svc: AccountLinksService, db: Database
) -> None:
    from moneybin.mcp.confirmation import ConfirmationBroker

    _edit_absorbed_limit_after_preview(db)
    previewed = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)
    broker = ConfirmationBroker(ttl_seconds=60)
    now = datetime.now()
    token = broker.issue(
        mcp_accounts._account_link_binding(  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
            decision_id=_DECISION,
            target_account_id=_SURVIVOR,
            keep_name="survivor",
            impact=previewed,
        ),
        now=now,
    )
    grant = broker.consume(token, now=now)
    _edit_absorbed_limit_during_confirmation(db)

    def verify(impact: Any) -> None:
        grant.verify(
            mcp_accounts._account_link_binding(  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
                decision_id=_DECISION,
                target_account_id=_SURVIVOR,
                keep_name="survivor",
                impact=impact,
            )
        )

    with pytest.raises(UserError) as excinfo:
        svc.set(
            _DECISION,
            target_account_id=_SURVIVOR,
            decided_by="user",
            verify_accept=verify,
        )

    assert excinfo.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert _row(db, _SURVIVOR) is None
    assert _decision_status(db, _DECISION) == "pending"


def test_the_cli_drift_check_refuses_a_moved_value_edited_after_approval(
    svc: AccountLinksService, db: Database
) -> None:
    from moneybin.cli.commands.accounts import links as cli_links

    _edit_absorbed_limit_after_preview(db)
    previewed = svc.accept_impact(_DECISION, target_account_id=_SURVIVOR)
    plan = cli_links._plan_merge(db, _DECISION, _SURVIVOR)  # pyright: ignore[reportPrivateUsage]  # test exercises the drift seam
    approved = cli_links._ApprovedMerge(  # pyright: ignore[reportPrivateUsage]  # test exercises the drift seam
        sentence=plan.blast_radius,
        links=previewed.link_ids,
        decisions=previewed.decision_ids,
        lot_selections_before=previewed.lot_selections_before,
        lot_selections_after=previewed.lot_selections_after,
        manual_identity=previewed.manual_identity,
        settings_moved=previewed.settings_moved,
        settings_kept=previewed.settings_kept,
        settings_revision=previewed.settings_revision,
    )
    _edit_absorbed_limit_during_confirmation(db)

    with pytest.raises(UserError) as excinfo:
        svc.set(
            _DECISION,
            target_account_id=_SURVIVOR,
            decided_by="user",
            verify_accept=cli_links.merge_drift_check(db, _DECISION, approved),  # pyright: ignore[reportPrivateUsage]  # test exercises the drift seam
        )

    assert excinfo.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert _row(db, _SURVIVOR) is None
    assert _decision_status(db, _DECISION) == "pending"


def test_the_identity_batch_binding_refuses_a_moved_value_edited_after_approval(
    svc: AccountLinksService, db: Database
) -> None:
    from moneybin.mcp.tools import reviews as mcp_reviews

    _edit_absorbed_limit_after_preview(db)
    requests: list[IdentityDecisionRequest] = [
        AccountLinkDecisionRequest(
            kind="account_link",
            decision_id=_DECISION,
            decision="accept",
            target_id=_SURVIVOR,
        )
    ]
    reviews = ReviewDecisionsService(db, actor="mcp")
    approved = mcp_reviews._identity_binding(  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
        requests, reviews.plan_identity(requests)
    )
    _edit_absorbed_limit_during_confirmation(db)

    def verify(plan: Any) -> None:
        live = mcp_reviews._identity_binding(requests, plan)  # pyright: ignore[reportPrivateUsage]  # test exercises confirmation seam
        if live.canonical_bytes() != approved.canonical_bytes():
            raise UserError(
                "Identity-link state changed after preflight.",
                code=error_codes.MUTATION_CONFIRMATION_MISMATCH,
            )

    with pytest.raises(UserError) as excinfo:
        reviews.apply_identity(requests, verify=verify)

    assert excinfo.value.code == error_codes.MUTATION_CONFIRMATION_MISMATCH
    assert _row(db, _SURVIVOR) is None
    assert _decision_status(db, _DECISION) == "pending"


@pytest.mark.parametrize("survivor_type", [None, "credit"])
def test_merge_reconciles_canonical_type_override(
    svc: AccountLinksService, db: Database, survivor_type: str | None
) -> None:
    _put(db, _ABSORBED, account_type="depository", official_name="Moved name")
    _put(db, _SURVIVOR, account_type=survivor_type)
    plan = svc.plan_settings(_ABSORBED, _SURVIVOR)
    assert "account_type" in (plan.kept if survivor_type else plan.moved)

    svc.set(_DECISION, target_account_id=_SURVIVOR)

    row = _row(db, _SURVIVOR)
    assert row is not None
    assert row["account_type"] == (survivor_type or "depository")
    assert row["official_name"] == "Moved name"


def test_label_merge_preserves_existing_canonical_type_override(
    svc: AccountLinksService, db: Database
) -> None:
    _put(db, _ABSORBED, official_name="Moved name")
    _put(db, _SURVIVOR, account_type="credit")
    svc.set(_DECISION, target_account_id=_SURVIVOR)
    row = _row(db, _SURVIVOR)
    assert row is not None
    assert row["account_type"] == "credit"


@pytest.mark.parametrize(
    ("field", "value"),
    [("account_type", "investment"), ("account_subtype", "brokerage")],
)
def test_moved_classification_restates_account_projections(
    svc: AccountLinksService,
    db: Database,
    rematch: MagicMock,
    restate: MagicMock,
    field: str,
    value: str,
) -> None:
    _put(db, _ABSORBED, **{field: value})
    svc.set(_DECISION, target_account_id=_SURVIVOR)
    row = _row(db, _SURVIVOR)
    assert row is not None
    stamp = row[f"{field}_changed_at"]
    assert stamp is not None and stamp.utcoffset() == timedelta(0)
    assert row[field] == value
    _assert_rebuilt_by_the_rematch_alone(db, rematch, restate)
