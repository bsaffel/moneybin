"""The client-visible tool count is a public-surface fact with a hard client ceiling.

MoneyBin retired client-driven progressive disclosure (`mcp-architecture.md` §3):
every registered tool is visible at connect, so "registered" and "visible" are the
same number. That number is not free — Cascade (Windsurf), a client `mcp install`
supports, enforces a hard ceiling on how many tools it will hold at once.

These tests pin the count so crossing a client's limit is a conscious act recorded
in a diff, not something a user discovers when their tools silently stop working.
"""

import asyncio
import importlib
import inspect
import json
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest
from fastmcp.tools import FunctionTool
from mcp.types import Tool

from moneybin.mcp.surface import (
    ADMITTED_OUTPUT_SCHEMA_NAMES,
    HARD_TOOL_LIMIT,
    STANDARD_TOOL_COUNT,
    STANDARD_TOOL_NAMES,
    WINDSURF_ACTIVE_TOOL_CAP,
    assert_surface_contract,
    description_budget_violations,
)
from moneybin.mcp.surface_inventory import SurfaceInventory

FIXTURES_PATH = Path(__file__).parents[2] / "fixtures/mcp_surface"
BASELINE_PATH = FIXTURES_PATH / "baseline-2026-07-17.json"
STANDARD_PATH = FIXTURES_PATH / "standard.json"

_REPLACED_TOOL_NAME_COHORTS = {
    "system_status": frozenset({
        "system_status",
        "system_doctor",
        "transactions_categorize_stats",
    }),
    "system_audit": frozenset({
        "system_audit",
        "system_audit_history",
        "system_audit_get",
    }),
    "accounts": frozenset({
        "accounts",
        "accounts_get",
        "accounts_summary",
        "accounts_resolve",
    }),
    "accounts_balances": frozenset({
        "accounts_balances",
        "accounts_balance_history",
        "accounts_balance_assertions",
        "accounts_balance_reconcile",
    }),
    "investments": frozenset({
        "investments",
        "investments_holdings",
        "investments_lots",
        "investments_gains",
        "investments_securities",
    }),
    "transactions": frozenset({"transactions_get"}),
    "transactions_categorize_rules": frozenset({"transactions_categorize_rules"}),
    "reviews": frozenset({
        "review",
        "transactions_categorize_pending",
        "transactions_categorize_auto_review",
        "transactions_matches_pending",
        "transactions_matches_history",
        "accounts_links_pending",
        "accounts_links_history",
        "merchants_links_pending",
        "merchants_links_history",
        "investments_securities_links_pending",
        "investments_securities_links_history",
    }),
    "taxonomy": frozenset({"categories", "merchants"}),
    "import_status": frozenset({
        "import_status",
        "import_formats",
        "import_inbox_pending",
    }),
    "gsheet": frozenset({"gsheet", "gsheet_status"}),
    "privacy": frozenset({"privacy_status", "privacy_log"}),
    "accounts_balance_assert": frozenset({
        "accounts_balance_assert",
        "accounts_balance_assertion_delete",
    }),
    "transactions_annotate": frozenset({
        "transactions_notes_add",
        "transactions_notes_edit",
        "transactions_notes_delete",
        "transactions_tags_set",
        "transactions_tags_rename",
        "transactions_splits_set",
    }),
    "transactions_categorize_rules_set": frozenset({
        "transactions_categorize_rules_create",
        "transactions_categorize_rules_delete",
    }),
    "reviews_decide": frozenset({
        "transactions_matches_set",
        "transactions_categorize_auto_accept",
    }),
    "identity_links_decide": frozenset({
        "accounts_links_set",
        "merchants_links_set",
        "investments_securities_links_set",
    }),
    "taxonomy_set": frozenset({
        "categories_create",
        "categories_set",
        "categories_delete",
        "merchants_create",
    }),
    "privacy_consent_set": frozenset({
        "privacy_consent_grant",
        "privacy_consent_revoke",
    }),
}

# Every figure below moved once on the mcp 2 upgrade, for two reasons that are
# not about any tool's own prose: the protocol gained a `title` per tool, and
# the inventory now dumps with by_alias=True, so the metadata key is its real
# wire name `_meta` rather than `meta` — one byte per tool. Each candidate grew
# by its title plus that byte; each replaced-cohort sum grew by one byte per
# tool in the cohort. The per-tool comments below predate that shift and still
# describe the prose growth that earned each figure.
_CANONICAL_CARRYING_WEIGHT_BYTES = {
    "system_status": (921, 2_728),
    "system_audit": (770, 1_961),
    "accounts": (846, 2_244),
    "accounts_balances": (1_177, 2_790),
    # Grew 116 bytes when display conversion gave the holdings total a currency
    # to be denominated in: `data.total_market_value` is now published across
    # currencies, so the description has to say which unit it is in and when it
    # is still null. `data.applied_rates` then cost 61 more — a converted total
    # that cannot be audited back to the rate behind it fails Requirement 10,
    # and an agent that cannot read the field from the description never asks
    # for it — paid for by tightening the prose around it, which is why this
    # lands 4 bytes under the pre-provenance figure. -64.1% against the four
    # tools it replaced. One further byte says what `withheld` actually means:
    # it covered only a wrong share count, and a position is also withheld when
    # its lots disagree on currency — an agent reading the old wording sends the
    # user to reconcile shares that are already right. The last 5 bytes name
    # `source_overlap`, the status a position carries when its account's ledger
    # arrives from two sources at once, and say that the lots and gains views
    # degrade with it: it nulls its money exactly like `unpriced` does, so an
    # agent that cannot read it from the description reports a double-counted
    # portfolio as an incomplete one — and, told only about holdings, walks
    # from the withheld figure to the double-counted one next door. Then 5 bytes
    # came back out when `source_overlap` left `valuation_status`: unreconciled
    # rows now publish their figures, so the description names
    # `reconciliation_status` and the three views it marks instead.
    "investments": (1_785, 4_913),
    "transactions": (1_311, 2_384),
    "transactions_categorize_rules": (605, 319),
    # Grew 244 bytes for the rule-conflict queue: one more `kind` enum member
    # plus the sentence saying what that queue holds. A caller who cannot read
    # from the description that `rule_conflicts` names both rules and the
    # category each assigns has to open the queue to find out what it is.
    # Plus 21 bytes for the investment_matches read selector.
    # Plus 220 for the source_categories queue: one more `kind` enum member and
    # the sentence routing its terms to taxonomy_set, without which an agent
    # cannot tell that queue resolves through a write tool, not a decide tool.
    # Plus 136 for the account_names queue, which also resolves through a write
    # tool rather than a decide tool.
    # Plus 109 so an agent knows a pending match already carries both transactions
    # and need not look each one up, and which way their amounts are signed.
    "reviews": (1_452, 8_698),
    "taxonomy": (689, 622),
    "import_status": (667, 1_239),
    "gsheet": (459, 1_018),
    "privacy": (609, 1_009),
    # This tool, transactions_categorize_rules_set, and identity_links_decide
    # each grew 4–16 bytes when their undo hint spelled its keyword
    # (`system_audit_undo(operation_id=...)`): the docs scanner requires keyword
    # arguments in every public call example, and the generated MCP reference
    # makes each description public text.
    "accounts_balance_assert": (1_455, 1_681),
    "transactions_annotate": (3_490, 3_659),
    # Plus the conflict refusal: a target claiming an active rule's matcher
    # under a different category fails the *whole* batch with
    # `taxonomy_rule_conflict`. An agent that reads the refusal as a partial
    # failure retries the batch instead of opening the conflict queue.
    "transactions_categorize_rules_set": (3_332, 2_672),
    # The one cohort whose candidate now costs more than the four tools it
    # replaced (5,054 vs 2,568). The overrun includes disclosures the replaced
    # tools never owed. First: accepting a match can reverse a transfer the
    # user accepted, and an agent that cannot read that from the description
    # reports the reversal as a clean accept. Then more for the rule-conflict
    # variant — its own request schema plus the three resolutions, which are
    # not the accept/reject axis every other kind uses, so an agent given
    # only `kind="rule_conflict"` would guess "accept" and get a validation
    # error. Investment decisions add issued field choices, reject-only
    # validation, and whole-batch human confirmation. Registry-wide carrying
    # weight is measured from the fixtures below, including these additions.
    "reviews_decide": (5_054, 2_568),
    # Grew by the same disclosure, for the same reason: accepting an account
    # decision re-runs matching, which can reverse a transfer the user
    # accepted. Still less than half the cohort it replaced.
    #
    # Then 148 more to say that an accepted account link takes the prompt only
    # — no confirmation_token, and no fallback token for a client that cannot
    # prompt. That is a divergence from every other destructive tool, and the
    # description is the only place the agent can learn it: one that omitted it
    # would have the agent retry a merge with a token, read the refusal as a
    # bug, and route around the confirmation this exists to enforce.
    "identity_links_decide": (3_612, 5_765),
    # Grew 172 bytes advertising the rule its model validator already enforced:
    # a merchant subcategory requires a category. `SplitTarget` has carried the
    # same conditional in its JSON schema all along, so a client that validates
    # before calling saw the constraint for splits and not for merchants, and
    # could build a payload the schema promised was valid and the server then
    # refused.
    #
    # 36 of those bytes came back when the condition dropped its redundant
    # `state` test: the `absent` branch already forbids `subcategory`, so
    # naming `state` narrowed the `if` without narrowing what validates.
    #
    # 1,756 bytes for the source_category item: its variant schema, and the
    # description naming the item, its three states, the same-batch category,
    # the follow-through counts, and the table it writes, so an agent maps a
    # reviews(kind="source_categories") row without opening another tool.
    "taxonomy_set": (5_432, 3_227),
    "privacy_consent_set": (1_248, 2_190),
}

_STANDARD_CALLBACK_NAMES = {
    "system_status": "system_status_coarse",
    "system_audit": "system_audit_coarse",
    "system_audit_undo": "system_audit_undo",
    "profile": "profile",
    "profile_set": "profile_set",
    "reports": "reports",
    "accounts": "accounts_coarse",
    "accounts_set": "accounts_set",
    "accounts_balances": "accounts_balances_coarse",
    "accounts_balance_assert": "accounts_balance_assert_coarse",
    "accounts_links_run": "accounts_links_run",
    "investments": "investments_coarse",
    "investments_record": "investments_record",
    "investments_securities_set": "investments_securities_set",
    "investments_lots_select": "investments_lots_select",
    "transactions": "transactions_coarse",
    "transactions_create": "transactions_create",
    "transactions_annotate": "transactions_annotate_coarse",
    "transactions_categorize_assist": "transactions_categorize_assist",
    "transactions_categorize_commit": "transactions_categorize_commit",
    "transactions_categorize_run": "transactions_categorize_run",
    "transactions_categorize_rules": "transactions_categorize_rules_coarse",
    "transactions_categorize_rules_set": ("transactions_categorize_rules_set_coarse"),
    "reviews": "reviews_coarse",
    "reviews_decide": "reviews_decide_coarse",
    "identity_links_decide": "identity_links_decide_coarse",
    "taxonomy": "taxonomy_coarse",
    "taxonomy_set": "taxonomy_set_coarse",
    "import_files": "import_files_coarse",
    "import_preview": "import_preview_coarse",
    "import_confirm": "import_confirm_coarse",
    "import_status": "import_status_coarse",
    "import_revert": "import_revert_coarse",
    "import_inbox_sync": "import_inbox_sync_coarse",
    "import_labels_set": "import_labels_set_coarse",
    "sync_link": "sync_link_coarse",
    "sync_status": "sync_status_coarse",
    "sync_pull": "sync_pull_coarse",
    "sync_disconnect": "sync_disconnect",
    "gsheet": "gsheet_coarse",
    "gsheet_connect": "gsheet_connect_coarse",
    "gsheet_pull": "gsheet_pull_coarse",
    "gsheet_disconnect": "gsheet_disconnect_coarse",
    "export_run": "export_run",
    "exports_set": "exports_set",
    "privacy": "privacy_coarse",
    "privacy_consent_set": "privacy_consent_set_coarse",
    "refresh_run": "refresh_run",
    "sql_query": "sql_query",
    "sql_schema": "sql_schema",
}

_DEREGISTERED_CALLBACK_MODULES = (
    "moneybin.mcp.tools.accounts",
    "moneybin.mcp.tools.categories",
    "moneybin.mcp.tools.curation",
    "moneybin.mcp.tools.gsheet",
    "moneybin.mcp.tools.import_inbox",
    "moneybin.mcp.tools.import_tools",
    "moneybin.mcp.tools.investments",
    "moneybin.mcp.tools.merchants",
    "moneybin.mcp.tools.privacy",
    "moneybin.mcp.tools.system",
    "moneybin.mcp.tools.transactions",
    "moneybin.mcp.tools.transactions_categorize",
)

# The declared counts live in `moneybin.mcp.surface` because `mcp install` cites them
# in its Windsurf warning and cannot afford to boot the server to compute them. This
# module is what keeps that declaration honest against the live registry — bump it
# deliberately, not reflexively: read `docs/guides/mcp-clients.md` → Windsurf first,
# and account for the client's combined-server cap in the PR.


def _visible_tool_names() -> set[str]:
    """Tool names a connecting client actually receives (visibility filters applied)."""
    from moneybin.mcp.server import init_db, mcp

    init_db()
    return {tool.name for tool in asyncio.run(mcp.list_tools())}


def _inventory_server_sync() -> SurfaceInventory:
    from scripts.mcp_surface_snapshot import inventory_server

    return asyncio.run(inventory_server())


def _load_inventory(path: Path) -> SurfaceInventory:
    payload = json.loads(path.read_text())
    tools = [Tool.model_validate(row["definition"]) for row in payload["tools"]]
    return SurfaceInventory.from_tools(tools)


def _inventory(*tools: Tool) -> SurfaceInventory:
    return SurfaceInventory.from_tools(list(tools))


def _tool(
    name: str,
    description: str | None = "Describe a distinct operation.",
) -> Tool:
    return Tool(
        name=name,
        description=description,
        input_schema={"type": "object"},
    )


def test_surface_contract_rejects_name_drift() -> None:
    inventory = _inventory(_tool("accounts"))

    with pytest.raises(AssertionError, match="Missing: transactions"):
        assert_surface_contract(
            inventory,
            expected_names=frozenset({"transactions"}),
            enforce_hard_limit=False,
            enforce_description_budget=False,
        )


def test_surface_contract_enforces_hard_limit_when_enabled() -> None:
    inventory = _inventory(*[_tool(f"tool_{index}") for index in range(51)])

    with pytest.raises(AssertionError, match="exceeds 50 tools"):
        assert_surface_contract(
            inventory,
            expected_names=frozenset(tool.name for tool in inventory.tools),
            enforce_hard_limit=True,
            enforce_description_budget=False,
        )


def test_description_budget_violations_measure_each_kind_of_debt() -> None:
    shared_opening = (
        "A distinct operation does useful work for this domain and its callers."
    )
    inventory = _inventory(
        _tool("duplicate_one", f"{shared_opening} First variation."),
        _tool("duplicate_two", f"{shared_opening} Second variation."),
        _tool("long_sentence", f"{'x' * 121}. Short tail."),
        _tool("long_description", f"Short. {'x' * 900}"),
    )

    violations = description_budget_violations(inventory)
    observed = {(violation.tool_name, violation.budget) for violation in violations}

    assert ("duplicate_one", "opening") in observed
    assert ("duplicate_two", "opening") in observed
    assert ("long_sentence", "first_sentence") in observed
    assert ("long_description", "description") in observed


def test_description_budget_ignores_dots_inside_identifiers() -> None:
    inventory = _inventory(
        _tool(
            "dotted_identifier",
            "Inspect app.securities records with enough additional explanation "
            "that this opening sentence exceeds the one-hundred-and-twenty "
            "character selection budget.",
        )
    )

    violations = description_budget_violations(inventory)

    assert ("dotted_identifier", "first_sentence") in {
        (violation.tool_name, violation.budget) for violation in violations
    }


@pytest.mark.parametrize("description", [None, "", "   "])
def test_description_budget_rejects_missing_or_empty_prose(
    description: str | None,
) -> None:
    inventory = _inventory(_tool("missing_description", description))

    violations = description_budget_violations(inventory)

    assert [
        (
            violation.tool_name,
            violation.budget,
            violation.actual,
            violation.limit,
        )
        for violation in violations
    ] == [("missing_description", "missing_description", 0, 1)]


def test_surface_contract_enforces_description_budget_when_enabled() -> None:
    inventory = _inventory(_tool("long_description", f"Short. {'x' * 900}"))

    with pytest.raises(AssertionError, match="description budget"):
        assert_surface_contract(
            inventory,
            expected_names=frozenset({"long_description"}),
            enforce_hard_limit=False,
            enforce_description_budget=True,
        )


@pytest.mark.integration
async def test_every_replaced_callback_is_explicitly_internal_and_unregistered() -> (
    None
):
    """Every replaced cohort callback is inventoried and cannot be republished."""
    callbacks: list[Callable[..., object]] = []
    for module_name in _DEREGISTERED_CALLBACK_MODULES:
        module = importlib.import_module(module_name)
        module_callbacks = cast(
            tuple[Callable[..., object], ...],
            module._LEGACY_INTERNAL_CALLBACKS,
        )
        callbacks.extend(module_callbacks)

        for callback in module_callbacks:
            assert not any(name.startswith("_mcp_") for name in vars(callback))

    expected_names = {
        name for cohort in _REPLACED_TOOL_NAME_COHORTS.values() for name in cohort
    }
    assert {callback.__name__ for callback in callbacks} == expected_names
    assert len(callbacks) == len(expected_names)

    from moneybin.mcp.server import init_db, mcp

    init_db()
    live_callbacks: list[object] = []
    for name in STANDARD_TOOL_NAMES:
        tool = await mcp.get_tool(name)
        assert isinstance(tool, FunctionTool)
        live_callbacks.append(inspect.getclosurevars(tool.fn).nonlocals["fn"])
    assert {id(callback) for callback in callbacks}.isdisjoint({
        id(callback) for callback in live_callbacks
    })


@pytest.mark.integration
def test_standard_surface_is_smaller_than_baseline() -> None:
    baseline = _load_inventory(BASELINE_PATH)
    standard = _inventory_server_sync()

    assert baseline.total_bytes == 90_839
    assert standard.tool_count == 50
    assert standard.total_bytes < baseline.total_bytes
    assert {
        row.name for row in standard.tools if row.output_schema_bytes > 0
    } == ADMITTED_OUTPUT_SCHEMA_NAMES


def test_current_registry_respects_hard_limit_without_report_reservations() -> None:
    """Reports extend the catalog runner and never reserve MCP tool slots."""
    assert STANDARD_TOOL_COUNT == 50
    assert {"export_run", "exports_set"} <= STANDARD_TOOL_NAMES
    # At the hard maximum exactly, so the next admission must retire a tool.
    # 50 is a maximum, not a ceiling to stay under: equality still respects it.
    assert STANDARD_TOOL_COUNT == HARD_TOOL_LIMIT


@pytest.mark.integration
def test_no_advertised_aliases() -> None:
    actual = {row.name for row in _inventory_server_sync().tools}

    assert actual == STANDARD_TOOL_NAMES


@pytest.mark.integration
def test_standard_snapshot_matches_live_surface() -> None:
    expected = json.loads(STANDARD_PATH.read_text())
    actual = _inventory_server_sync()

    assert expected == actual.to_dict()


def test_carrying_weight_cohorts_use_canonical_definition_bytes() -> None:
    baseline = _load_inventory(BASELINE_PATH)
    standard = _load_inventory(STANDARD_PATH)
    baseline_rows = {row.name: row for row in baseline.tools}
    standard_rows = {row.name: row for row in standard.tools}

    assert set(_REPLACED_TOOL_NAME_COHORTS) == set(_CANONICAL_CARRYING_WEIGHT_BYTES)
    replaced_names = [
        name for cohort in _REPLACED_TOOL_NAME_COHORTS.values() for name in cohort
    ]
    assert len(replaced_names) == len(set(replaced_names))
    for operation, cohort in _REPLACED_TOOL_NAME_COHORTS.items():
        candidate_bytes, replaced_bytes = _CANONICAL_CARRYING_WEIGHT_BYTES[operation]
        assert standard_rows[operation].total_bytes == candidate_bytes
        assert sum(baseline_rows[name].total_bytes for name in cohort) == (
            replaced_bytes
        )


@pytest.mark.integration
def test_live_surface_matches_standard_registry() -> None:
    inventory = _inventory_server_sync()
    actual_names = frozenset(tool.name for tool in inventory.tools)

    assert actual_names == STANDARD_TOOL_NAMES, (
        f"missing={sorted(STANDARD_TOOL_NAMES - actual_names)!r}; "
        f"added={sorted(actual_names - STANDARD_TOOL_NAMES)!r}"
    )
    assert STANDARD_TOOL_COUNT == len(STANDARD_TOOL_NAMES) == inventory.tool_count
    assert STANDARD_TOOL_COUNT <= HARD_TOOL_LIMIT
    assert_surface_contract(
        inventory,
        expected_names=STANDARD_TOOL_NAMES,
        enforce_hard_limit=True,
        enforce_description_budget=True,
    )
    advertised = frozenset(
        tool.name for tool in inventory.tools if tool.output_schema_bytes > 0
    )
    assert advertised == ADMITTED_OUTPUT_SCHEMA_NAMES


@pytest.mark.integration
def test_standard_surface_fits_windsurf_active_tool_cap() -> None:
    assert STANDARD_TOOL_COUNT < WINDSURF_ACTIVE_TOOL_CAP


@pytest.mark.integration
async def test_live_tools_preserve_callback_schema_annotation_and_actor_identity() -> (
    None
):
    from moneybin.mcp.server import init_db, mcp

    init_db()
    callbacks: list[object] = []
    for name in sorted(STANDARD_TOOL_NAMES):
        tool = await mcp.get_tool(name)
        assert tool is not None
        assert isinstance(tool, FunctionTool)
        wire_callback = tool.fn
        closure = inspect.getclosurevars(wire_callback).nonlocals
        callback = closure["fn"]
        callbacks.append(callback)

        assert callback.__name__ == _STANDARD_CALLBACK_NAMES[name]
        actor = closure["privacy_actor"] or callback.__name__
        assert actor == name
        assert set(tool.parameters["properties"]) == set(
            inspect.signature(callback).parameters
        )
        assert tool.output_schema is None
        assert tool.annotations is not None
        assert tool.annotations.read_only_hint is getattr(
            callback, "_mcp_read_only", True
        )
        assert tool.annotations.destructive_hint is getattr(
            callback, "_mcp_destructive", False
        )
        assert tool.annotations.idempotent_hint is getattr(
            callback, "_mcp_idempotent", True
        )
        assert tool.annotations.open_world_hint is getattr(
            callback, "_mcp_open_world", False
        )

    assert len({id(callback) for callback in callbacks}) == STANDARD_TOOL_COUNT


@pytest.mark.integration
def test_nothing_is_hidden_from_connecting_clients() -> None:
    """Guards the §3 claim itself: no tool is quietly withheld at connect.

    If this ever fails, MoneyBin has grown a hidden-tool tier — which would change
    the Windsurf math below and mean the docs (and the cap arithmetic) are stale.
    """
    from moneybin.mcp.server import init_db, mcp

    init_db()
    registered = {tool.name for tool in asyncio.run(mcp._list_tools())}  # pyright: ignore[reportPrivateUsage]  # public API filters by visibility; we want the raw registry
    assert registered == _visible_tool_names()
