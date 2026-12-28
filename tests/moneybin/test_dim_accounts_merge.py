"""Integration tests: core.dim_accounts canonical-id grain + COALESCE merge (B5).

Decision 4: the dim is keyed on COALESCE(account_id, source_account_key) and
merges each field across the grain group instead of last-write-wins.

- No-null-clobber: a stronger source's structured field survives a later
  weaker-source NULL (old last-write-wins would null it).
- Collapse: ofx + csv rows sharing one canonical id produce exactly one row.
- Unlinked safety net: a row whose canonical account_id is still NULL (no
  accepted link yet) stays DISTINCT under its source-native key rather than
  collapsing every NULL account into one bad row.

Seeding mirrors test_stg_account_links_join.py: INSERT directly into raw.* +
app.account_links (bypassing AccountLinksRepo / audit-log pairing), then
materialize via sqlmesh and assert the projected dim columns.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from moneybin.database import Database, sqlmesh_context
from moneybin.extractors.account_identity import UNNAMED_ACCOUNT_LABEL
from moneybin.services.account_naming_service import name_unnamed_accounts
from moneybin.services.mutation_context import operation
from tests.moneybin.db_helpers import link_raw_accounts

pytestmark = pytest.mark.integration


# Digits, as a real ACCTID would be; synthetic.
_UNLINKED_KEY = "471166339912"


def _case_id(name: str) -> str:
    return f"mb21_dim_accounts_{name}"


def _insert_accepted_source_native(
    db: Database,
    *,
    link_id: str,
    account_id: str,
    ref_value: str,
    source_type: str,
    source_origin: str,
) -> None:
    """Seed one accepted source_native row in app.account_links."""
    db.execute(
        """
        INSERT INTO app.account_links
            (link_id, account_id, ref_kind, ref_value, source_type,
             source_origin, status, decided_by, decided_at)
        VALUES (?, ?, 'source_native', ?, ?, ?, 'accepted', 'auto', CURRENT_TIMESTAMP)
        """,  # test fixture, not executing user SQL
        [link_id, account_id, ref_value, source_type, source_origin],
    )


def _insert_ofx_account(
    db: Database,
    *,
    native_key: str,
    routing_number: str | None,
    institution_org: str,
    account_type: str,
    extracted_at: str,
    source_origin: str = "test_bank_ofx",
    institution_fid: str = "fid-ofx",
) -> None:
    db.execute(
        """
        INSERT INTO raw.ofx_accounts
            (source_account_key, routing_number, account_type, institution_org,
             institution_fid, source_file, source_type, source_origin,
             extracted_at, loaded_at)
        VALUES (?, ?, ?, ?, ?, '/tmp/test.ofx', 'ofx', ?,
                ?::TIMESTAMP, ?::TIMESTAMP)
        """,  # test fixture
        [
            native_key,
            routing_number,
            account_type,
            institution_org,
            institution_fid,
            source_origin,
            extracted_at,
            extracted_at,
        ],
    )


def _insert_tabular_account(
    db: Database,
    *,
    native_key: str,
    account_name: str,
    institution_name: str | None,
    account_type: str | None,
    extracted_at: str,
    source_origin: str = "test_bank_tab",
    account_number: str | None = None,
    account_label: str | None = None,
) -> None:
    db.execute(
        """
        INSERT INTO raw.tabular_accounts
            (source_account_key, account_name, account_label, account_type,
             institution_name, account_number, source_file, source_type,
             source_origin, import_id, extracted_at, loaded_at)
        VALUES (?, ?, ?, ?, ?, ?, '/tmp/test.csv', 'csv', ?, 'imp-tab-001',
                ?::TIMESTAMP, ?::TIMESTAMP)
        """,  # test fixture
        [
            native_key,
            account_name,
            account_label,
            account_type,
            institution_name,
            account_number,
            source_origin,
            extracted_at,
            extracted_at,
        ],
    )


def _seed_shared_canonical_ofx_and_tabular(db: Database) -> str:
    """Seed OFX (with routing) + a later tabular row (no routing) sharing one canonical id."""
    canonical_id = _case_id("shared")
    ofx_native = _case_id("shared_ofx_native")
    tab_native = _case_id("shared_tabular_native")

    # OFX: earlier, carries the routing number.
    _insert_ofx_account(
        db,
        native_key=ofx_native,
        routing_number="111000025",
        institution_org="Shared Bank OFX",
        account_type="CHECKING",
        extracted_at="2024-01-01 00:00:00",
        source_origin=_case_id("shared_ofx_origin"),
    )
    _insert_accepted_source_native(
        db,
        link_id=_case_id("shared_ofx_link"),
        account_id=canonical_id,
        ref_value=ofx_native,
        source_type="ofx",
        source_origin=_case_id("shared_ofx_origin"),
    )

    # Tabular: later, no routing (tabular staging always projects routing NULL).
    _insert_tabular_account(
        db,
        native_key=tab_native,
        account_name="Shared Checking",
        institution_name="Shared Bank CSV",
        account_type="checking",
        extracted_at="2024-06-01 00:00:00",
        source_origin=_case_id("shared_tabular_origin"),
    )
    _insert_accepted_source_native(
        db,
        link_id=_case_id("shared_tabular_link"),
        account_id=canonical_id,
        ref_value=tab_native,
        source_type="csv",
        source_origin=_case_id("shared_tabular_origin"),
    )
    return canonical_id


@pytest.fixture(scope="module")
def dim_accounts_cases_template(
    tmp_path_factory: pytest.TempPathFactory,
) -> Path:
    """One materialization over independently namespaced dim-account cases."""
    secret_store = MagicMock()
    secret_store.get_key.return_value = "test-encryption-key-for-unit-tests"
    db = Database(
        tmp_path_factory.mktemp("dim_accounts_merge") / "test.duckdb",
        secret_store=secret_store,
        no_auto_upgrade=True,
        read_only=False,
    )
    try:
        _seed_shared_canonical_ofx_and_tabular(db)

        _insert_tabular_account(
            db,
            native_key=_UNLINKED_KEY,
            account_name="Orphan Checking",
            institution_name="Orphan Bank",
            account_type="checking",
            extracted_at="2024-02-01 00:00:00",
            source_origin=_case_id("unlinked_origin"),
        )

        slug_canonical_id = _case_id("institution_slug")
        slug_ofx_native = _case_id("institution_slug_ofx_native")
        slug_tabular_native = _case_id("institution_slug_tabular_native")
        _insert_ofx_account(
            db,
            native_key=slug_ofx_native,
            routing_number="123000220",
            institution_org="USB",
            account_type="CHECKING",
            extracted_at="2024-01-01 00:00:00",
            institution_fid="5950",
            source_origin=_case_id("institution_slug_ofx_origin"),
        )
        _insert_accepted_source_native(
            db,
            link_id=_case_id("institution_slug_ofx_link"),
            account_id=slug_canonical_id,
            ref_value=slug_ofx_native,
            source_type="ofx",
            source_origin=_case_id("institution_slug_ofx_origin"),
        )
        _insert_tabular_account(
            db,
            native_key=slug_tabular_native,
            account_name="Shared Checking",
            institution_name="Shared Bank CSV",
            account_type="checking",
            extracted_at="2024-06-01 00:00:00",
            source_origin=_case_id("institution_slug_tabular_origin"),
        )
        _insert_accepted_source_native(
            db,
            link_id=_case_id("institution_slug_tabular_link"),
            account_id=slug_canonical_id,
            ref_value=slug_tabular_native,
            source_type="csv",
            source_origin=_case_id("institution_slug_tabular_origin"),
        )

        last_four_canonical_id = _case_id("ofx_last_four")
        last_four_native = "123456781212"
        _insert_ofx_account(
            db,
            native_key=last_four_native,
            routing_number="121000248",
            institution_org="WELLS FARGO",
            account_type="CHECKING",
            extracted_at="2024-01-01 00:00:00",
            source_origin=_case_id("ofx_last_four_origin"),
        )
        _insert_accepted_source_native(
            db,
            link_id=_case_id("ofx_last_four_link"),
            account_id=last_four_canonical_id,
            ref_value=last_four_native,
            source_type="ofx",
            source_origin=_case_id("ofx_last_four_origin"),
        )

        nameless_canonical_id = _case_id("nameless")
        nameless_native = _case_id("nameless_native")
        _insert_tabular_account(
            db,
            native_key=nameless_native,
            account_name="Row With No Bank Fields",
            institution_name=None,
            account_type=None,
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("nameless_origin"),
        )
        _insert_accepted_source_native(
            db,
            link_id=_case_id("nameless_link"),
            account_id=nameless_canonical_id,
            ref_value=nameless_native,
            source_type="csv",
            source_origin=_case_id("nameless_origin"),
        )

        _insert_tabular_account(
            db,
            native_key=_case_id("last_four_only_native"),
            account_name="Row With No Bank Fields",
            institution_name=None,
            account_type=None,
            account_number="9876554521",
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("last_four_only_origin"),
        )
        _insert_tabular_account(
            db,
            native_key=_case_id("subtype_last_four_native"),
            account_name="Row With No Bank Fields",
            institution_name=None,
            account_type="CHECKING",
            account_number="9876554521",
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("subtype_last_four_origin"),
        )

        for native_key, number in (
            (_case_id("shared_label_a_native"), "4001111"),
            (_case_id("shared_label_b_native"), "4002222"),
        ):
            _insert_tabular_account(
                db,
                native_key=native_key,
                account_name="HOUSEHOLD CHECKING",
                account_label="HOUSEHOLD CHECKING",
                institution_name="Test Bank",
                account_type="CHECKING",
                account_number=number,
                extracted_at="2024-03-01 00:00:00",
                source_origin=_case_id("shared_label_origin"),
            )

        _insert_tabular_account(
            db,
            native_key=_case_id("label_no_number_native"),
            account_name="Vacation Fund",
            account_label="Vacation Fund",
            institution_name="Test Bank",
            account_type="SAVINGS",
            account_number=None,
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("label_no_number_origin"),
        )

        _insert_tabular_account(
            db,
            native_key=_case_id("label_non_latin_native"),
            account_name="Row With A Non-Latin Label",
            account_label="储蓄账户",
            institution_name="Test Bank",
            account_type="SAVINGS",
            account_number="4001111",
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("label_non_latin_origin"),
        )

        _insert_tabular_account(
            db,
            native_key=_case_id("label_sentinel_native"),
            account_name="Row Whose Label Says Nothing Names It",
            account_label=UNNAMED_ACCOUNT_LABEL,
            institution_name="Test Bank",
            account_type="SAVINGS",
            account_number="4001111",
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("label_sentinel_origin"),
        )

        _insert_tabular_account(
            db,
            native_key=_case_id("label_unicode_digits_native"),
            account_name="Row Whose Masked Tail Is Not Latin",
            account_label="Primary ****٦٧٨٩ account",
            institution_name="Test Bank",
            account_type="SAVINGS",
            account_number="4001111",
            extracted_at="2024-03-01 00:00:00",
            source_origin=_case_id("label_unicode_digits_origin"),
        )

        link_raw_accounts(db, skip=frozenset({_UNLINKED_KEY}))
        with sqlmesh_context(db) as ctx:
            ctx.plan(auto_apply=True, no_prompts=True)
        name_unnamed_accounts(db, actor="system")
        return db.path
    finally:
        db.close()


@pytest.fixture()
def dim_accounts_cases(
    tmp_path: Path,
    request: pytest.FixtureRequest,
    dim_accounts_cases_template: Path,
) -> Database:
    """An isolated, writable copy of the shared planned baseline."""
    path = tmp_path / "test.duckdb"
    shutil.copy(dim_accounts_cases_template, path)
    path.chmod(0o600)
    secret_store = MagicMock()
    secret_store.get_key.return_value = "test-encryption-key-for-unit-tests"
    db = Database(
        path,
        secret_store=secret_store,
        no_auto_upgrade=True,
        assume_initialized=True,
        read_only=False,
    )
    request.addfinalizer(db.close)
    return db


@pytest.mark.slow
def test_dim_accounts_no_null_clobber(dim_accounts_cases: Database) -> None:
    """A later tabular row (routing NULL) must NOT null the OFX routing_number.

    Old last-write-wins (ROW_NUMBER ORDER BY extracted_at DESC) would pick the
    later tabular row and emit routing_number = NULL. The per-field merge keeps
    the OFX value.
    """
    db = dim_accounts_cases
    canonical_id = _case_id("shared")

    row = db.execute(
        "SELECT routing_number, institution_fid FROM core.dim_accounts WHERE account_id = ?",
        [canonical_id],
    ).fetchone()

    assert row is not None, "merged canonical row missing from core.dim_accounts"
    assert row[0] == "111000025", (
        f"routing_number: expected OFX value to survive, got {row[0]!r}"
    )
    assert row[1] == "fid-ofx", (
        f"institution_fid: expected OFX value to survive, got {row[1]!r}"
    )


@pytest.mark.slow
def test_dim_accounts_collapses_sources_to_one_row(
    dim_accounts_cases: Database,
) -> None:
    """OFX + CSV rows sharing one canonical id collapse to exactly one dim row."""
    db = dim_accounts_cases
    canonical_id = _case_id("shared")

    count = db.execute(
        "SELECT COUNT(*) FROM core.dim_accounts WHERE account_id = ?",
        [canonical_id],
    ).fetchone()
    assert count is not None
    assert count[0] == 1, f"expected exactly one merged row, got {count[0]}"


@pytest.mark.slow
def test_an_unlinked_account_is_absent_not_keyed_by_its_source_key(
    dim_accounts_cases: Database,
) -> None:
    """No link means no row: the source key may be an account number."""
    db = dim_accounts_cases
    raw = db.execute(
        "SELECT COUNT(*) FROM raw.tabular_accounts WHERE source_account_key = ?",
        [_UNLINKED_KEY],
    ).fetchone()
    assert raw == (1,)

    dim = repr(db.execute("SELECT * FROM core.dim_accounts").fetchall())
    assert _UNLINKED_KEY not in dim
    assert "Orphan Bank" not in dim
    nulls = db.execute(
        "SELECT COUNT(*) FROM core.dim_accounts WHERE account_id IS NULL"
    ).fetchone()
    assert nulls == (0,)


@pytest.mark.slow
def test_a_resolved_institution_slug_outranks_later_unresolved_text(
    dim_accounts_cases: Database,
) -> None:
    """A registry-resolved slug must survive a later source that only has raw text.

    institution_slug is the column account matching compares, and only some
    sources can resolve it: OFX has a <FID>, a spreadsheet has whatever its
    Institution column was typed as. When an unregistered spelling merges into
    an account whose slug came from the registry, ordering that merge by pure
    recency lets the raw text overwrite the canonical slug — and the next
    import for that bank then compares 'us_bank' against 'Shared Bank CSV',
    misses the account, and mints a duplicate.

    Every other authority-sensitive field in this merge already orders by
    (source_rank, recency); institution_slug ranks on whether the value
    resolved, which is the property that actually makes it comparable.

    The fixture isolates that ranking alone: the OFX row is *earlier*, so
    recency on its own would pick the tabular text. 'Shared Bank CSV' is
    deliberately absent from seeds.institutions — a registered spelling would
    resolve and the two branches would agree.
    """
    db = dim_accounts_cases
    canonical_id = _case_id("institution_slug")

    row = db.execute(
        "SELECT institution_slug FROM core.dim_accounts WHERE account_id = ?",
        [canonical_id],
    ).fetchone()

    assert row is not None, "merged canonical row missing from core.dim_accounts"
    assert row[0] == "us_bank", (
        f"institution_slug: expected the registry-resolved slug to survive the "
        f"later unresolved text, got {row[0]!r}"
    )


@pytest.mark.slow
def test_last_four_derived_for_ofx_without_account_settings(
    dim_accounts_cases: Database,
) -> None:
    """OFX account without app.account_settings gets last_four derived from ACCTID digits.

    Verifies the Decision 8 capture layer: last_four is derived from source fields
    (OFX source_account_key) when no user-set app.account_settings row exists.
    """
    db = dim_accounts_cases
    canonical_id = _case_id("ofx_last_four")

    row = db.execute(
        "SELECT last_four, account_name FROM core.dim_accounts WHERE account_id = ?",
        [canonical_id],
    ).fetchone()
    assert row is not None, "derived-last4 canonical row missing from core.dim_accounts"
    assert row[0] == "1212", f"expected derived last_four 1212, got {row[0]!r}"
    assert "1212" not in row[1], "a name never carries the last four"


@pytest.mark.slow
@pytest.mark.parametrize(
    ("case", "account_name", "handle", "asks"),
    [
        ("label_no_number_native", "Vacation Fund", "vacation-fund", False),
        # A letter in any script counts, and so does a digit.
        ("label_non_latin_native", "储蓄账户", "储蓄账户", False),
        ("label_unicode_digits_native", "Primary account", "primary-account", True),
        # A re-imported export carries the placeholder, which names nothing.
        ("label_sentinel_native", "Test Bank Savings", "test-bank-savings", True),
        ("subtype_last_four_native", "Checking", "checking", True),
    ],
)
def test_the_naming_step_names_accounts_the_import_did_not(
    dim_accounts_cases: Database,
    case: str,
    account_name: str,
    handle: str,
    asks: bool,
) -> None:
    """The stored name reaches core, and a suggested one is queued for review."""
    account_id = _case_id(case)
    assert dim_accounts_cases.execute(
        "SELECT account_name, handle FROM core.dim_accounts WHERE account_id = ?",
        [account_id],
    ).fetchone() == (account_name, handle)
    status = dim_accounts_cases.execute(
        "SELECT status FROM app.account_name_reviews WHERE account_id = ?",
        [account_id],
    ).fetchone()
    assert status == (("pending",) if asks else None)


@pytest.mark.slow
def test_accounts_a_source_calls_the_same_thing_get_numbers(
    dim_accounts_cases: Database,
) -> None:
    """One label on two accounts, and nothing at all to go on for two others."""
    names = [
        str(row[0])
        for row in dim_accounts_cases.execute(
            "SELECT account_name FROM core.dim_accounts "
            "WHERE account_id IN (?, ?) ORDER BY account_name",
            [_case_id("shared_label_a_native"), _case_id("shared_label_b_native")],
        ).fetchall()
    ]
    assert names == ["HOUSEHOLD CHECKING", "HOUSEHOLD CHECKING 2"]
    bare = {
        str(row[0])
        for row in dim_accounts_cases.execute(
            "SELECT account_name FROM core.dim_accounts WHERE account_id IN (?, ?)",
            [_case_id("nameless"), _case_id("last_four_only_native")],
        ).fetchall()
    }
    assert bare == {"Account", "Account 2"}


@pytest.mark.slow
def test_the_naming_step_leaves_named_accounts_alone(
    dim_accounts_cases: Database,
) -> None:
    """A second run has nothing to do, and an unnamed account shows the placeholder."""
    db = dim_accounts_cases
    assert name_unnamed_accounts(db, actor="system") == 0
    account_id = _case_id("label_no_number_native")
    db.execute("DELETE FROM app.account_names WHERE account_id = ?", [account_id])
    assert db.execute(
        "SELECT account_name, handle FROM core.dim_accounts WHERE account_id = ?",
        [account_id],
    ).fetchone() == (UNNAMED_ACCOUNT_LABEL, None)
    with operation() as setting_change:
        assert name_unnamed_accounts(db, actor="system") == 1
    # Undoing whatever started the transform must not take the name away.
    assert db.execute(
        "SELECT COUNT(*) FROM app.audit_log WHERE operation_id = ?", [setting_change]
    ).fetchone() == (0,)
