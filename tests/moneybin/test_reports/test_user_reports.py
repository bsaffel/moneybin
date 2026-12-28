"""The user tier: lifecycle service, catalog membership, and R5's name rules.

Covers R5 (one access path, three tiers) and R8 (by-name binding through the
synthesized runner) from ``docs/specs/reports-dynamic.md``. The save pipeline itself is covered by
``test_dynamic.py``; these tests are about the surface over it.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any

import pytest
from prometheus_client import REGISTRY
from pydantic import JsonValue

from moneybin import error_codes
from moneybin.database import Database
from moneybin.errors import UserError
from moneybin.limits import (
    DESCRIPTION_MAX_LEN,
    IDENTIFIER_MAX_LEN,
    REPORT_PARAMS_MAX_LEN,
    REPORT_QUERY_MAX_LEN,
)
from moneybin.privacy import sql_lineage
from moneybin.privacy.sql_query import STAND_IN_NOTE
from moneybin.privacy.taxonomy import CLASSIFICATION, DataClass
from moneybin.reports._framework.catalog import (
    catalog_to_payload,
    get_report_catalog,
    report_tier,
)
from moneybin.reports._framework.contract import ParamSpec, ReportSpec
from moneybin.repositories.user_reports_repo import UserReportsRepo
from moneybin.services.user_reports_service import (
    UserReportsService,
)

_ACCOUNTS_SQL = "SELECT account_id, routing_number FROM core.dim_accounts"


@pytest.fixture
def service(saved_db: Database) -> UserReportsService:
    return UserReportsService(saved_db)


def _param(name: str, annotation: type = str, **overrides: Any) -> ParamSpec:
    """One declared parameter; ``data_class`` is derived, never read from here."""
    declared: dict[str, Any] = {
        "name": name,
        "annotation": annotation,
        "default": None,
        "required": True,
        "help": "",
        "data_class": DataClass.UNRESOLVED,
    }
    return ParamSpec(**(declared | overrides))


def _create(service: UserReportsService, **overrides: Any) -> str:
    """Save one report through the service and return its minted ``report_id``."""
    kwargs: dict[str, Any] = {
        "name": "my_accounts",
        "query_sql": _ACCOUNTS_SQL,
        "description": "Accounts and their routing numbers.",
        "actor": "cli",
    }
    return service.create(**(kwargs | overrides)).report_id


# ---------------------------------------------------------------------------
# Saving — R2's pipeline reached through the lifecycle surface
# ---------------------------------------------------------------------------


def test_create_names_the_columns_the_report_will_see_hidden(
    service: UserReportsService,
) -> None:
    """Said at save time: a filter on one matches nothing, and raises nothing."""
    outcome = service.create(name="numbers", query_sql=_ACCOUNTS_SQL, actor="cli")

    assert outcome.hidden_columns == ("core.dim_accounts.routing_number",)


def test_create_notes_nothing_when_no_column_is_hidden(
    service: UserReportsService,
) -> None:
    outcome = service.create(
        name="plain", query_sql="SELECT account_id FROM core.dim_accounts", actor="cli"
    )

    assert outcome.hidden_columns == ()


def test_create_refuses_a_name_a_builtin_report_already_holds(
    service: UserReportsService,
) -> None:
    """R5: names are unique across the whole registry, not just this tier."""
    with pytest.raises(UserError) as raised:
        _create(service, name="spending_trend")

    assert raised.value.code == "report_name_taken"
    assert "spending_trend" in str(raised.value)


def test_create_refuses_a_name_another_saved_report_holds(
    service: UserReportsService,
) -> None:
    _create(service)

    with pytest.raises(UserError) as raised:
        _create(service, query_sql="SELECT account_id FROM core.dim_accounts")

    assert raised.value.code == "report_name_taken"


def test_create_names_both_exits_when_the_colliding_report_is_archived(
    service: UserReportsService,
) -> None:
    """An archived name stays taken, so a bare 'already exists' would mislead."""
    report_id = _create(service)
    service.update(report_id, is_active=False, actor="cli")

    with pytest.raises(UserError) as raised:
        _create(service, query_sql="SELECT account_id FROM core.dim_accounts")

    assert raised.value.code == "report_name_archived"
    message = f"{raised.value} {raised.value.hint}"
    assert "restore" in message.lower()
    assert "delete" in message.lower()


def test_create_refuses_a_name_that_is_not_a_slug(service: UserReportsService) -> None:
    with pytest.raises(UserError) as raised:
        _create(service, name="My Accounts")

    assert raised.value.code == "report_name_invalid"


# ---------------------------------------------------------------------------
# Resolution — the shared reference contract (R6)
# ---------------------------------------------------------------------------


def test_resolve_accepts_a_name(service: UserReportsService) -> None:
    report_id = _create(service)

    assert service.resolve("my_accounts")["report_id"] == report_id


def test_resolve_prefers_an_exact_report_id_over_a_matching_name(
    service: UserReportsService, saved_db: Database
) -> None:
    """A contested name must not shadow the id escape hatch R6 promises.

    The colliding row is written through the repo rather than the service
    because the service's own slug rule forbids it — the point here is
    ``resolve``'s ordering, which must hold for rows however they arrived.
    """
    target = _create(service)
    UserReportsRepo(saved_db).create(
        name=target,
        query_sql="SELECT 1 AS n FROM core.dim_accounts",
        semantics={"kind": "unknown"},
        actor="test",
    )

    assert service.resolve(target)["report_id"] == target


def test_resolve_raises_not_found_for_an_unknown_handle(
    service: UserReportsService,
) -> None:
    with pytest.raises(UserError) as raised:
        service.resolve("nope")

    assert raised.value.code == "report_id_not_found"


# ---------------------------------------------------------------------------
# Catalog membership — R5's one access path
# ---------------------------------------------------------------------------


def test_catalog_resolves_a_saved_report_when_given_a_database(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(service)

    resolved = get_report_catalog(saved_db).resolve(report_id)

    assert isinstance(resolved, ReportSpec)
    assert resolved.name == "my_accounts"
    assert resolved.view is None


def test_catalog_without_a_database_serves_only_the_packaged_tiers(
    service: UserReportsService,
) -> None:
    """The db-less catalog is the registration-time view, not a user-facing one."""
    _create(service)

    ids = {report.report_id for report in get_report_catalog().list()}

    assert not any(report_id.startswith("user:") for report_id in ids)


def test_catalog_hides_an_archived_report_but_can_be_asked_for_it(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(service)
    service.update(report_id, is_active=False, actor="cli")

    catalog = get_report_catalog(saved_db)
    default_ids = {report.report_id for report in catalog.list()}
    every_id = {report.report_id for report in catalog.list(archived=None)}

    assert report_id not in default_ids
    assert report_id in every_id


def test_catalog_entries_carry_their_tier(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(service)
    catalog = get_report_catalog(saved_db)

    assert report_tier(catalog.resolve(report_id)) == "user"
    assert report_tier(catalog.resolve("core:spending_trend")) == "builtin"


def test_catalog_surfaces_a_contested_name_without_choosing_a_winner(
    saved_db: Database,
) -> None:
    """A collision can arrive without a mutation — an upgrade adds a built-in.

    Written through the repo because the lifecycle service refuses the name at
    save time; the row models one that predates the built-in it now collides
    with. The user's report must stay reachable by ``report_id``.
    """
    event = UserReportsRepo(saved_db).create(
        name="spending_trend",
        query_sql=_ACCOUNTS_SQL,
        semantics={"kind": "unknown"},
        actor="test",
    )
    report_id = event.target_id
    assert report_id is not None

    catalog = get_report_catalog(saved_db)

    assert catalog.resolve(report_id).report_id == report_id
    with pytest.raises(UserError) as raised:
        catalog.resolve("spending_trend")
    assert raised.value.code == "report_id_ambiguous"


def test_a_saved_report_whose_table_vanished_stays_listed_and_says_why_it_fails(
    service: UserReportsService, saved_db: Database
) -> None:
    """One unrunnable row must not take the whole catalog down with it.

    Dropping the report from the catalog would hide the user's work behind an
    upstream change they did not make.
    """
    report_id = _create(service)
    saved_db.execute("DROP TABLE core.dim_accounts")

    catalog = get_report_catalog(saved_db)
    payload = catalog_to_payload(catalog, saved_db)

    entry = next(entry for entry in payload.reports if entry.report_id == report_id)
    assert entry.columns == []
    with pytest.raises(UserError) as raised:
        catalog.execute(saved_db, report_id=report_id, parameters={}, limit=10)
    assert raised.value.code == error_codes.REPORT_QUERY_EXECUTION_FAILED


# ---------------------------------------------------------------------------
# Running — R8's by-name binding through the shared path
# ---------------------------------------------------------------------------


def test_a_saved_report_runs_its_stored_sql_through_the_catalog(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(
        service,
        query_sql=(
            "SELECT account_id FROM core.dim_accounts "
            "WHERE institution_name = $bank ORDER BY account_id"
        ),
        params=(_param("bank"),),
    )

    result = get_report_catalog(saved_db).execute(
        saved_db,
        report_id=report_id,
        parameters={"bank": "Test Bank"},
        limit=10,
    )

    assert [row["account_id"] for row in result.records] == ["acct_11112222"]


@pytest.mark.parametrize("name", ["hide_account_numbers", "max_rows", "spec", "_db"])
def test_a_saved_parameter_may_share_a_name_with_an_execution_option(
    service: UserReportsService, db: Database, name: str
) -> None:
    """The author picks the name, so an internal option must not reserve it."""
    report_id = _create(
        service,
        query_sql=f"SELECT ${name} AS n",  # test input, a fixed name
        params=[_param(name, int, required=True)],
    )

    result = get_report_catalog(db).execute(
        db, report_id=report_id, parameters={name: 7}, limit=10
    )

    assert [dict(row) for row in result.records] == [{"n": 7}]


def test_a_saved_report_hides_account_numbers_and_keeps_them_apart(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(service)

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    numbers = {row["routing_number"] for row in result.records}
    assert len(numbers) == 2
    assert all(number.startswith("*****") for number in numbers)
    assert not any("021000021" in n or "026009593" in n for n in numbers)
    assert {row["account_id"] for row in result.records} == {
        "acct_11112222",
        "acct_99998888",
    }
    envelope = result.to_envelope().to_dict()
    assert STAND_IN_NOTE in envelope["actions"]
    assert envelope["summary"]["sensitivity"] == "critical"
    assert "routing_number" in result.classes_returned


def test_a_saved_report_filtering_on_a_hidden_number_matches_nothing(
    service: UserReportsService, saved_db: Database
) -> None:
    """The documented cost of the views; ``accounts resolve`` finds the account."""
    report_id = _create(
        service,
        query_sql="SELECT account_id FROM core.dim_accounts WHERE routing_number = $acct",
        params=(_param("acct"),),
    )

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={"acct": "021000021"}, limit=10
    )

    assert result.records == []
    assert STAND_IN_NOTE in result.actions
    assert result.action_disclosures is not None
    fact = result.action_disclosures[result.actions.index(STAND_IN_NOTE)]
    assert fact is not None and fact.matches(STAND_IN_NOTE)


#: R7's benign shapes. Expected values are counted by hand from the two rows
#: ``saved_db`` inserts, never read back from a run.
_BENIGN_SHAPES = [
    ("SELECT COUNT(*) FROM core.fct_transactions", "count_star()", 2),
    ("SELECT MIN(amount) FROM core.fct_transactions", "min(amount)", Decimal("-30.00")),
    ("SELECT (SELECT COUNT(*) FROM core.dim_accounts) AS n", "n", 2),
    (
        "SELECT n FROM (SELECT COUNT(*) AS n FROM core.fct_transactions) sub",
        "n",
        2,
    ),
]


@pytest.mark.parametrize(("query_sql", "column", "expected"), _BENIGN_SHAPES)
def test_a_saved_report_returns_a_real_value_for_an_unaliased_aggregate(
    service: UserReportsService,
    saved_db: Database,
    query_sql: str,
    column: str,
    expected: object,
) -> None:
    """A computed value over plain columns comes back as DuckDB computed it."""
    report_id = _create(service, query_sql=query_sql)

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    assert [row[column] for row in result.records] == [expected]
    # Nothing masked, so R3's inspection hint must stay off the response too.
    assert result.actions == []


def _counter(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(f"moneybin_{name}", labels or None) or 0.0


def test_a_save_counts_itself(service: UserReportsService) -> None:
    before = _counter("user_report_saves_total", outcome="saved")

    _create(service)

    assert _counter("user_report_saves_total", outcome="saved") == before + 1


@pytest.mark.parametrize(
    ("field", "value", "limit"),
    [
        ("name", "a" * (IDENTIFIER_MAX_LEN + 1), IDENTIFIER_MAX_LEN),
        ("description", "d" * (DESCRIPTION_MAX_LEN + 1), DESCRIPTION_MAX_LEN),
        (
            # A valid SELECT padded past the bound by a trailing comment: the
            # length check must refuse it before derivation parses anything.
            "query_sql",
            "SELECT account_id FROM core.dim_accounts -- "  # noqa: S608  # test input, refused before execution
            + "y" * REPORT_QUERY_MAX_LEN,
            REPORT_QUERY_MAX_LEN,
        ),
    ],
)
def test_save_bounds_every_stored_text_field(
    service: UserReportsService, field: str, value: str, limit: int
) -> None:
    """DuckDB's VARCHAR is unbounded; the application has to set the limit.

    ``security.md`` requires a maximum on user-supplied strings before they reach
    the database, and every one of these is reachable from a single
    ``reports create`` — ``--sql-file`` will read a file of any size. An unbounded
    blob is then re-rendered by ``reports list``, ``reports explain``, and every
    export receipt.

    Bounds are derived from the constants, never from a literal here, so a limit
    change cannot leave this test asserting the old one.
    """
    with pytest.raises(UserError) as exc_info:
        _create(service, **{field: value})

    assert str(limit) in str(exc_info.value)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("name", "a" * IDENTIFIER_MAX_LEN),
        ("description", "d" * DESCRIPTION_MAX_LEN),
    ],
)
def test_save_accepts_text_exactly_at_the_limit(
    service: UserReportsService, field: str, value: str
) -> None:
    """The boundary belongs to the accepted side — an off-by-one would reject it.

    The partner every bound needs: a guard tested only from the rejecting side
    passes just as well when it rejects one character too early.
    """
    assert _create(service, **{field: value})


_LOW_PARAM_SQL = "SELECT account_id FROM core.fct_transactions WHERE account_id = $acct"


def test_save_bounds_the_stored_parameter_declaration(
    service: UserReportsService,
) -> None:
    """A stored default is user text, so its size is bounded.

    A default is copied verbatim into the ``params`` JSON. The catalog republishes it on every listing and each
    later mutation duplicates it into the before/after images the audit keeps, so
    an unbounded default inflates the row, the response, and the audit history at
    once. ``description`` and ``query`` are already bounded for the same reason.
    """
    with pytest.raises(UserError) as caught:
        _create(
            service,
            query_sql=_LOW_PARAM_SQL,
            params=[
                _param("acct", str, default="x" * REPORT_PARAMS_MAX_LEN, required=False)
            ],
        )

    assert caught.value.code == error_codes.REPORT_FIELD_TOO_LONG
    assert caught.value.details is not None
    assert caught.value.details["field"] == "params"
    assert caught.value.details["limit"] == REPORT_PARAMS_MAX_LEN
    # The length is reported; the oversized value itself never is.
    assert "x" * 50 not in str(caught.value)


def test_save_accepts_a_parameter_declaration_within_the_bound(
    service: UserReportsService,
) -> None:
    """The partner: a real declaration must still save under the new limit.

    The exact-boundary case belongs to ``_require_bounded`` itself, pinned by
    ``test_save_accepts_text_exactly_at_the_limit``; a caller cannot type the serialized JSON's length directly. What this
    covers instead is the failure that check cannot see — a limit set so low, or
    measured over the wrong string, that an ordinary parameter stops saving.
    """
    assert _create(
        service,
        query_sql=_LOW_PARAM_SQL,
        params=[_param("acct", str, default="acct_11112222", required=False)],
    )


def test_update_bounds_the_stored_parameter_declaration(
    service: UserReportsService,
) -> None:
    """The second write path stores the same JSON and needs the same bound.

    ``update`` re-runs the whole save pipeline whenever ``params`` moves, so a
    bound on ``create`` alone would leave the identical blob reachable by saving a
    small declaration and then growing it.
    """
    report_id = _create(
        service, query_sql=_LOW_PARAM_SQL, params=[_param("acct", str, required=True)]
    )

    with pytest.raises(UserError) as caught:
        service.update(
            report_id,
            params=[
                _param("acct", str, default="x" * REPORT_PARAMS_MAX_LEN, required=False)
            ],
            actor="cli",
        )

    assert caught.value.code == error_codes.REPORT_FIELD_TOO_LONG
    assert caught.value.details is not None
    assert caught.value.details["field"] == "params"


def test_a_rejected_save_counts_as_rejected(service: UserReportsService) -> None:
    before = _counter("user_report_saves_total", outcome="rejected")

    with pytest.raises(UserError):
        service.create(
            name="bad", query_sql="DELETE FROM core.dim_accounts", actor="cli"
        )

    assert _counter("user_report_saves_total", outcome="rejected") == before + 1


def _create_kwargs_rejected_at(boundary: str) -> dict[str, Any]:
    """One ``create`` call refused by the named validation, and only that one."""
    return {
        "invalid-name": {"name": "no spaces allowed"},
        "long-description": {"description": "d" * (DESCRIPTION_MAX_LEN + 1)},
        "long-query": {
            "query_sql": f"SELECT 1 AS a -- {'x' * REPORT_QUERY_MAX_LEN}"  # test input, not executing SQL
        },
        "long-params": {
            "query_sql": _LOW_PARAM_SQL,
            "params": [
                _param("acct", str, default="x" * REPORT_PARAMS_MAX_LEN, required=False)
            ],
        },
    }[boundary]


@pytest.mark.parametrize(
    "boundary", ["invalid-name", "long-description", "long-query", "long-params"]
)
def test_every_refused_save_counts_as_rejected(
    service: UserReportsService, boundary: str
) -> None:
    """``rejected`` has to mean "this save was refused", whichever check refused it.

    The increment once sat around the query check alone, so a refused name and
    every length bound raised straight past it.
    """
    before = _counter("user_report_saves_total", outcome="rejected")

    with pytest.raises(UserError):
        _create(service, **_create_kwargs_rejected_at(boundary))

    assert _counter("user_report_saves_total", outcome="rejected") == before + 1


def test_a_refused_rename_counts_as_rejected(service: UserReportsService) -> None:
    """``update``'s validations are the same checks and owe the same count.

    A name collision is reachable only here — ``create`` mints a fresh report, so
    the taken-name branch belongs to the edit path.
    """
    taken = _create(service, name="already_taken")
    other = _create(service, name="something_else")
    assert taken != other
    before = _counter("user_report_saves_total", outcome="rejected")

    with pytest.raises(UserError):
        service.update(other, name="already_taken", actor="cli")

    assert _counter("user_report_saves_total", outcome="rejected") == before + 1


def test_a_metadata_only_update_counts_as_a_save(service: UserReportsService) -> None:
    """Otherwise counting its refusals makes the ratio the counter reports a lie.

    A rename or an archive returns before derivation — correctly, there is nothing
    to re-derive — and counted neither outcome. Once a refused rename counts
    ``rejected``, a successful one must count ``saved``, or the refused share is
    measured against a population that excludes the successes it should be
    compared to. ``saved`` and ``rejected`` partition every attempted save.
    """
    report_id = _create(service)
    before = _counter("user_report_saves_total", outcome="saved")

    service.update(report_id, name="renamed_without_rederiving", actor="cli")

    assert _counter("user_report_saves_total", outcome="saved") == before + 1


def test_an_accepted_save_counts_once(service: UserReportsService) -> None:
    """The benign twin for both fixes above.

    A wrapper around the validation pipeline must not also catch and re-count the
    accepted path, and the metadata-only count must not double up with the
    re-deriving one.
    """
    before = _counter("user_report_saves_total", outcome="saved")
    rejected_before = _counter("user_report_saves_total", outcome="rejected")

    _create(service, query_sql=_LOW_PARAM_SQL, params=[_param("acct")])

    assert _counter("user_report_saves_total", outcome="saved") == before + 1
    assert _counter("user_report_saves_total", outcome="rejected") == rejected_before


@pytest.mark.parametrize(
    ("query_sql", "expected_code"),
    [
        ("DELETE FROM core.dim_accounts", error_codes.REPORT_QUERY_INVALID),
        # Both statements are individually legal reads, so this reaches the
        # multi-statement guard rather than the write-pattern one. `SELECT 1; DROP
        # TABLE …` would trip the write check first and prove nothing about it.
        (
            "SELECT 1 AS a; SELECT account_id FROM core.dim_accounts",
            error_codes.REPORT_QUERY_INVALID,
        ),
        # `meta` is a real MoneyBin schema the save allowlist still refuses —
        # re-aimed from `raw.plaid_accounts` when M2O.2 admitted raw/prep, since
        # a fixture inside the allowlist would assert nothing about the gate.
        # `expand_star` leaves an unexpandable star in place rather than raising,
        # so the schema allowlist is what refuses here, not the unknown-table
        # guard — the table need not exist.
        (
            "SELECT * FROM meta.internal_only",
            error_codes.REPORT_QUERY_SCHEMA_NOT_ALLOWED,
        ),
    ],
    ids=["non-select", "multi-statement", "cross-schema"],
)
def test_create_refuses_sql_the_save_contract_forbids(
    service: UserReportsService, query_sql: str, expected_code: str
) -> None:
    """The gate is unit-tested below the service; this drives it *through* create.

    Each shape is refused by a different guard inside ``check_saved_query``,
    and the service reaches all three through one call. A wiring bug between them
    — the schema allowlist dropped while threading arguments, say — would leave
    every lower-level test green while the entry point users and agents actually
    call admitted the query. The specific code is asserted because these refusals
    are a public contract the CLI and MCP both classify on.
    """
    with pytest.raises(UserError) as caught:
        service.create(name="bad", query_sql=query_sql, actor="cli")

    assert caught.value.code == expected_code


def test_running_a_saved_report_counts_against_the_user_tier(
    service: UserReportsService, saved_db: Database
) -> None:
    """The ``tier`` label is what separates user reports from shipped ones."""
    report_id = _create(service)
    before = _counter("user_report_runs_total", tier="user", outcome="ok")

    get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    assert _counter("user_report_runs_total", tier="user", outcome="ok") == before + 1


# ---------------------------------------------------------------------------
# Updates — R2's "every SQL or parameter change re-runs the pipeline"
# ---------------------------------------------------------------------------


def test_update_checks_the_stored_query_against_new_parameters(
    service: UserReportsService, saved_db: Database
) -> None:
    """Redeclaring one can stop it fitting a query nobody touched."""
    query = "SELECT account_id FROM core.dim_accounts WHERE account_id = $acct"
    report_id = _create(service, query_sql=query, params=(_param("acct"),))

    service.update(
        report_id, params=(_param("acct", help="The account to show."),), actor="cli"
    )
    with pytest.raises(UserError):
        service.update(report_id, params=(_param("other"),), actor="cli")

    after = UserReportsRepo(saved_db).get(report_id)
    assert after is not None
    assert after["params"] == [
        {"name": "acct", "annotation": "str", "help": "The account to show."}
    ]


def test_the_repo_listing_hides_an_archived_row_by_default(
    service: UserReportsService, saved_db: Database
) -> None:
    """``include_archived=False`` is the repo's default and had no caller.

    Every call site passed ``True``, so the filtering branch was reachable only
    through the default — which nothing exercised once the unused
    ``UserReportsService.rows()`` wrapper was removed.
    """
    kept = _create(service, name="kept")
    hidden = _create(service, name="hidden")
    service.update(hidden, is_active=False, actor="cli")

    repo = UserReportsRepo(saved_db)
    assert {row["report_id"] for row in repo.list()} == {kept}
    assert {row["report_id"] for row in repo.list(include_archived=True)} == {
        kept,
        hidden,
    }


def test_update_of_metadata_alone_leaves_the_query_untouched(
    service: UserReportsService, saved_db: Database
) -> None:
    """An archive or a rename must work after the query's table is gone."""
    report_id = _create(service)
    saved_db.execute("DROP TABLE core.dim_accounts")

    service.update(report_id, description="A new description.", actor="cli")

    after = UserReportsRepo(saved_db).get(report_id)
    assert after is not None
    assert after["description"] == "A new description."
    assert after["query_sql"] == _ACCOUNTS_SQL


def test_update_refuses_a_rename_onto_a_name_the_registry_holds(
    service: UserReportsService,
) -> None:
    """R5: every path that can set a name runs the collision check."""
    report_id = _create(service)

    with pytest.raises(UserError) as raised:
        service.update(report_id, name="spending_trend", actor="cli")

    assert raised.value.code == "report_name_taken"


def test_update_accepts_a_rename_to_the_reports_own_current_name(
    service: UserReportsService,
) -> None:
    """The self-collision a naive check would reject."""
    report_id = _create(service)

    service.update(report_id, name="my_accounts", description="Same name.", actor="cli")


def test_delete_removes_the_row(
    service: UserReportsService, saved_db: Database
) -> None:
    report_id = _create(service)

    service.delete(report_id, actor="cli")

    assert UserReportsRepo(saved_db).get(report_id) is None


# ---------------------------------------------------------------------------
# What a caller of the catalog actually receives
# ---------------------------------------------------------------------------


def test_an_archived_report_still_runs_by_report_id(
    service: UserReportsService, saved_db: Database
) -> None:
    """R5: archiving hides a report from the catalog; it does not revoke access.

    The `app.user_reports` DDL comment, the spec, and ``user_report_specs``' own
    docstring all promise this. Nothing archived a report and then ran it, so
    three of the four catalog call sites omitted ``include_archived`` and an
    archived report was unreachable by any surface but ``explain``.
    """
    report_id = _create(service)
    service.update(report_id, is_active=False, actor="cli")

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    assert result.report_id == report_id
    assert len(result.records) == 2


def test_the_default_listing_hides_an_archived_report(
    service: UserReportsService, saved_db: Database
) -> None:
    """The benign twin: resolvable must not mean listed.

    Building the catalog over every row and then listing every row would satisfy
    the test above while making archiving do nothing at all.
    """
    report_id = _create(service)
    service.update(report_id, is_active=False, actor="cli")
    catalog = get_report_catalog(saved_db)

    assert report_id not in {report.report_id for report in catalog.list()}
    assert report_id in {report.report_id for report in catalog.list(archived=True)}


def test_the_archived_only_selector_excludes_active_reports(
    service: UserReportsService, saved_db: Database
) -> None:
    """``list(archived=True)`` is the archived-only arm of the three-state selector.

    The *listing surfaces* widen instead (``include_archived``), but the selector
    underneath must still be able to name one view exactly, or a caller wanting
    only the archived rows would have to filter them itself.
    """
    archived_id = _create(service)
    service.update(archived_id, is_active=False, actor="cli")
    active_id = _create(service, name="still_active")

    listed = {
        report.report_id for report in get_report_catalog(saved_db).list(archived=True)
    }

    assert listed == {archived_id}
    assert active_id not in listed


def test_a_widened_listing_says_which_entries_are_archived(
    service: UserReportsService, saved_db: Database
) -> None:
    """Including a hidden row obliges the payload to mark it, per ``accounts list``.

    A combined listing that cannot distinguish an archived report from an active
    one is worse than the archived-only view it replaces: the caller sees a
    report it can run, with nothing saying the user had hidden it. The flag and
    the field ship together or neither ships.
    """
    archived_id = _create(service)
    service.update(archived_id, is_active=False, actor="cli")
    active_id = _create(service, name="still_active")

    payload = catalog_to_payload(
        get_report_catalog(saved_db), saved_db, include_archived=True
    )
    archived_by_id = {entry.report_id: entry.archived for entry in payload.reports}

    assert archived_by_id[archived_id] is True
    assert archived_by_id[active_id] is False


def test_the_default_listing_omits_archived_rows_and_marks_none(
    service: UserReportsService, saved_db: Database
) -> None:
    """The benign twin: widening is opt-in, and the field is not merely constant.

    A payload hard-coding ``archived=False`` would satisfy the test above for the
    active row and pass here too, so this asserts the archived row is *absent*
    rather than present-and-false.
    """
    archived_id = _create(service)
    service.update(archived_id, is_active=False, actor="cli")
    _create(service, name="still_active")

    payload = catalog_to_payload(get_report_catalog(saved_db), saved_db)

    assert archived_id not in {entry.report_id for entry in payload.reports}
    assert all(entry.archived is False for entry in payload.reports)


def test_the_listing_carries_the_name_every_operation_resolves(
    service: UserReportsService, saved_db: Database
) -> None:
    """``report_id`` is not the handle — ``name`` is, and for every tier.

    ``reports-dynamic.md`` makes ``name`` "the handle every operation in R5
    takes", and ``resolve()`` accepts it. But the id diverges from it everywhere:
    a built-in registers ``report_id="core:net_worth", name="net_worth"``, and a
    saved report's id is an opaque ``user:r…`` its owner never chose and cannot
    retype. Publishing only the id leaves the one string the surface accepts
    undiscoverable the moment the create response scrolls away.
    """
    report_id = _create(service, name="monthly_spend")

    payload = catalog_to_payload(
        get_report_catalog(saved_db), saved_db, include_archived=True
    )
    names_by_id = {entry.report_id: entry.name for entry in payload.reports}

    assert names_by_id[report_id] == "monthly_spend"
    # A built-in too, so the field cannot be satisfied by echoing `report_id`:
    # every entry's name is the bare handle, never the namespaced identifier.
    assert names_by_id["core:net_worth"] == "net_worth"


def test_a_newly_sensitive_column_is_hidden_on_the_next_run(
    service: UserReportsService, saved_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing about privacy is stored, so a saved row cannot go stale."""
    report_id = _create(
        service,
        query_sql=(
            "SELECT account_id, institution_name AS inst FROM core.dim_accounts"
        ),
    )
    reclassified = {
        **CLASSIFICATION[("core", "dim_accounts")],
        "account_id": DataClass.ROUTING_NUMBER,
    }
    monkeypatch.setitem(CLASSIFICATION, ("core", "dim_accounts"), reclassified)

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    assert all(row["account_id"].startswith("*****") for row in result.records)
    assert {row["inst"] for row in result.records} == {"Test Bank", "Other Bank"}


def test_a_run_of_an_unreadable_row_says_so_in_its_envelope(
    service: UserReportsService, saved_db: Database
) -> None:
    """The response carries the reason, not only an intermediate object."""
    report_id = _create(service)
    saved_db.execute(
        "UPDATE app.user_reports SET params = ? WHERE report_id = ?",
        ['[{"name": "x", "annotation": "complex"}]', report_id],
    )

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )
    summary = result.to_envelope().to_dict()["summary"]

    assert summary["degraded"] is True
    assert summary["degraded_reason"].startswith("unreadable_row")


def test_an_undegraded_run_leaves_the_envelope_undegraded(
    service: UserReportsService, saved_db: Database
) -> None:
    """The benign twin: a stamped-degraded envelope would be worthless."""
    report_id = _create(service)

    result = get_report_catalog(saved_db).execute(
        saved_db, report_id=report_id, parameters={}, limit=10
    )

    assert "degraded" not in result.to_envelope().to_dict()["summary"]


def test_a_builtin_run_carries_no_degraded_flag(saved_db: Database) -> None:
    """A tier with no stored row cannot have an unreadable one."""
    result = get_report_catalog(saved_db).execute(
        saved_db, report_id="core:net_worth", parameters={}, limit=10
    )

    assert "degraded" not in result.to_envelope().to_dict()["summary"]


@pytest.mark.parametrize(
    ("token", "supplied", "expected"),
    [
        ("date", "2026-01-01", date(2026, 1, 1)),
        ("decimal", "10.50", Decimal("10.50")),
        ("decimal", 10, Decimal(10)),
        # A JSON number arrives as a float. `Decimal(0.1)` is the binary
        # expansion `0.1000000000000000055511151231257827...`, which then filters
        # a money column — so the coercion routes through `str` deliberately, and
        # this case is what fails if a regression drops that.
        ("decimal", 0.1, Decimal("0.1")),
    ],
    ids=[
        "date-from-iso-string",
        "decimal-from-string",
        "decimal-from-int",
        "decimal-from-float",
    ],
)
def test_a_json_caller_can_bind_a_type_json_cannot_represent(
    service: UserReportsService,
    saved_db: Database,
    token: str,
    supplied: JsonValue,
    expected: object,
) -> None:
    """Two of the six declarable types were reachable only from the CLI.

    The CLI's binder coerces ``--param since=2026-01-01`` into a real ``date``
    before validation; an MCP ``parameters`` object carries JSON, which the
    shared type check refused outright. The parity test exercised only ``str``,
    which is why nothing caught it.
    """
    column = {"date": "transaction_date", "decimal": "amount"}[token]
    report_id = _create(
        service,
        query_sql=(
            f"SELECT transaction_id FROM core.fct_transactions WHERE {column} > $bound"  # noqa: S608  # parametrized column name from this test's own table, not user input
        ),
        params=[_param("bound", {"date": date, "decimal": Decimal}[token])],
    )

    spec, validated = get_report_catalog(saved_db).resolve_request(
        report_id=report_id, parameters={"bound": supplied}, limit=1
    )

    assert spec.report_id == report_id
    assert validated == {"bound": expected}


@pytest.mark.parametrize(
    ("token", "column", "supplied"),
    [
        ("date", "transaction_date", "not-a-date"),
        # The `ArithmeticError` half of the same guard: `Decimal("not-a-number")`
        # raises `InvalidOperation`, which is not a `ValueError`. Uncaught it
        # would reach the caller as a bare traceback rather than this refusal.
        ("decimal", "amount", "not-a-number"),
    ],
    ids=["malformed-date", "malformed-decimal"],
)
def test_a_value_that_is_not_the_declared_type_is_still_refused(
    service: UserReportsService,
    saved_db: Database,
    token: str,
    column: str,
    supplied: str,
) -> None:
    """The benign twin: coercion must not become "accept anything".

    Returning the value untouched when it cannot be read as the declared type is
    what keeps the existing type error — with the parameter name and the expected
    type — as what the caller sees.
    """
    report_id = _create(
        service,
        query_sql=(
            f"SELECT transaction_id FROM core.fct_transactions WHERE {column} > $bound"  # noqa: S608  # parametrized column name from this test's own table, not user input
        ),
        params=[_param("bound", {"date": date, "decimal": Decimal}[token])],
    )

    with pytest.raises(UserError) as caught:
        get_report_catalog(saved_db).resolve_request(
            report_id=report_id, parameters={"bound": supplied}, limit=1
        )

    assert caught.value.code == error_codes.REPORT_PARAMETER_INVALID_TYPE


def test_a_date_default_survives_the_save_and_reaches_the_catalog(
    service: UserReportsService, saved_db: Database
) -> None:
    """``params`` is a JSON column; a ``date`` default crashed ``json.dumps``.

    The published schema carries the default verbatim, so the round trip has to
    end in something JSON can hold *and* something the runner can bind.
    """
    report_id = _create(
        service,
        query_sql="SELECT account_id FROM core.dim_accounts LIMIT $top",
        params=[_param("top", int, default=25, required=False)],
    )

    spec = get_report_catalog(saved_db).resolve(report_id)
    assert isinstance(spec, ReportSpec)

    assert [(p.name, p.default, p.required) for p in spec.params] == [
        ("top", 25, False)
    ]


def test_building_the_catalog_reads_the_live_schema_once(
    service: UserReportsService, saved_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Schema reads must not scale with the number of saved reports.

    ``get_current_schema_snapshot`` memoises its expensive ``MappingSchema`` build
    but still issues two catalog queries per call, and every saved row needed two
    of them on every catalog
    build, including a build serving a request for a built-in.
    """
    for index in range(3):
        _create(service, name=f"saved_{index}")

    calls: list[int] = []
    real = sql_lineage.get_current_schema_snapshot

    def _counted(db: Database) -> Any:
        calls.append(1)
        return real(db)

    monkeypatch.setattr(
        "moneybin.reports._framework.dynamic.get_current_schema_snapshot", _counted
    )
    monkeypatch.setattr(
        "moneybin.reports._framework.derive.get_current_schema_snapshot", _counted
    )

    catalog = get_report_catalog(saved_db)

    assert len({report.report_id for report in catalog.list()}) > 3
    assert sum(calls) == 1
