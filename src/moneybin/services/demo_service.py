"""Orchestrates `moneybin demo`: a populated, categorized, doctor-clean profile.

Thin business-logic layer the CLI wraps. Composes existing primitives — profile
creation, the persona synthetic generator, the refresh cascade, doctor, and net
worth — into a dedicated ``demo`` profile. No new data-generation code lives
here; this is orchestration only.

**Isolation by construction.** Demo only ever targets its own ``demo`` profile —
there is no arbitrary ``--profile`` target, so it cannot be pointed at a real
financial profile. Re-running rebuilds that profile's database from scratch
rather than surgically deleting generated rows. A fresh database leaves no
orphaned derived state (so a re-run with a different persona/seed still ends
doctor-clean) and needs no raw mutation of audited ``app.*`` tables, which may
only be written through their ``*Repo`` (Invariant 10).
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import TYPE_CHECKING

from moneybin import error_codes
from moneybin.errors import UserError
from moneybin.tables import OFX_TRANSACTIONS, TABULAR_TRANSACTIONS

if TYPE_CHECKING:
    from pathlib import Path

    from moneybin.database import Database
    from moneybin.orchestration.refresh import RefreshResult

logger = logging.getLogger(__name__)

DEMO_PROFILE = "demo"
DEMO_DEFAULT_SEED = 42


@dataclass(frozen=True, slots=True)
class DemoCurrencySegment:
    """One currency's own-unit totals from ``core:net_worth_currencies``."""

    currency_code: str | None
    account_count: int
    total_assets: Decimal
    total_liabilities: Decimal
    net_worth: Decimal


@dataclass(frozen=True)
class DemoResult:
    """Structured outcome of a demo run — rendered by the CLI in text or json."""

    profile: str
    persona: str
    seed: int
    account_count: int
    transaction_count: int
    # Demo promises a *categorized* profile, and doctor's coverage check is
    # warn-only — so coverage has to be in the success signal, or a run that
    # categorized nothing still reports clean.
    categorized_count: int
    doctor_failing: int
    doctor_failing_names: list[str]
    # Warnings do not fail a demo, but the receipt must not call a profile clean
    # that `system doctor` warns about.
    doctor_warning_names: list[str]
    # None once the profile holds more than one currency: no single total is
    # meaningful before conversion (multi-currency.md Requirement 5), so the
    # figure each currency does have lives in `per_currency`. A single-currency
    # profile — the common case — still gets the scalars it always did.
    net_worth: Decimal | None
    total_assets: Decimal | None
    total_liabilities: Decimal | None
    per_currency: list[DemoCurrencySegment]
    # The default profile demo displaced, so the CLI can name the way back.
    # None when no default was set (or it was already `demo`).
    previous_default: str | None
    # Text-only receipt context. JSON retains its established envelope shape.
    start_date: date
    end_date: date
    reporting_timezone: str = "UTC"
    inbox_dir: Path | None = None


class DemoProfileNotOursError(UserError):
    """A `demo` profile exists that the generator didn't create, or holds real data.

    Rebuilding it would destroy data we can't prove is synthetic, so refuse.
    """

    def __init__(self) -> None:
        """Build a user-facing refusal naming the safe recovery path."""
        super().__init__(
            f"Profile {DEMO_PROFILE!r} already exists and was not created by "
            f"'moneybin demo' (or holds real data). Refusing to rebuild it.",
            code=error_codes.MUTATION_INVALID_INPUT,
            hint=(
                f"💡 Back up anything you need, then "
                f"'moneybin profile delete {DEMO_PROFILE}' and re-run 'moneybin demo'."
            ),
        )


class DemoRefreshFailedError(UserError):
    """A step of the refresh cascade failed while building the demo profile.

    `refresh()` reports match/transform/categorize crashes as returned errors, not
    exceptions — an anticipated runtime condition, not a programmer error. Demo's
    whole premise is a clean, categorized pipeline, so it can't continue; surface
    it as a `UserError` so the CLI prints a clean message (and still emits a JSON
    envelope) instead of an unclassified traceback.
    """

    def __init__(self, detail: str) -> None:
        """Build a user-facing failure naming the profile to rebuild."""
        super().__init__(
            f"Demo refresh failed: {detail}",
            code=error_codes.REFRESH_MODEL_FAILED,
            hint=(
                f"💡 Re-run 'moneybin demo --yes' to rebuild the "
                f"{DEMO_PROFILE!r} profile from scratch."
            ),
        )


def _count_categorized(db: Database) -> int:
    """Transactions that came out of the pipeline with a category."""
    from moneybin.tables import FCT_TRANSACTIONS

    try:
        row = db.execute(
            f"SELECT COUNT(*) FROM {FCT_TRANSACTIONS.full_name} "  # TableRef constant
            f"WHERE category IS NOT NULL"
        ).fetchone()
    except Exception:  # core views absent (transform mocked/not run)
        return 0
    return int(row[0]) if row else 0


def _check_refresh(result: RefreshResult) -> None:
    """Abort the demo if any refresh step reported a failure.

    `refresh()` reports crashes as returned errors rather than exceptions, so an
    unchecked call fails silently. Demo's whole premise is a clean, categorized
    pipeline — a half-built profile is worse than none.

    Every step is checked, not a named few: a step added to the pipeline later
    joins this gate on its own, rather than crashing into a demo that reports
    success because nobody remembered to name it here.
    """
    error = result.error or next(
        (stage.error for stage in result.stages if stage.error is not None), None
    )
    if error:
        raise DemoRefreshFailedError(str(error))


def _count_transactions(db: Database) -> int:
    try:
        row = db.execute(
            f"SELECT (SELECT COUNT(*) FROM {OFX_TRANSACTIONS.full_name}) "
            f"+ (SELECT COUNT(*) FROM {TABULAR_TRANSACTIONS.full_name})"  # TableRef constants
        ).fetchone()
        return int(row[0]) if row else 0
    except Exception:  # tables may not exist in a fresh DB
        return 0


def _rebuild_database(profile: str) -> None:
    """Replace the profile's database with a fresh, empty one.

    Simpler and safer than surgically deleting generated rows: a new database has
    no orphaned derived state, and it needs no raw mutation of audited ``app.*``
    tables. Callers MUST have verified the profile is ours and holds no real data
    first — this destroys the file.
    """
    from pathlib import Path

    from moneybin.config import get_settings
    from moneybin.database import init_db

    db_path = get_settings().database.path
    Path(str(db_path) + ".wal").unlink(missing_ok=True)
    db_path.unlink(missing_ok=True)
    init_db(db_path, profile=profile)
    logger.info(f"⚙️  Rebuilt demo database for profile {profile!r}")


class DemoService:
    """Set up (or refresh) the dedicated demo profile end-to-end."""

    def profile_has_data(self) -> bool:
        """True if the demo profile's database exists and already holds data."""
        from moneybin.config import (
            clear_current_profile,
            get_current_profile,
            set_current_profile,
        )
        from moneybin.database import DatabaseNotInitializedError, get_database

        try:
            original: str | None = get_current_profile(auto_resolve=False)
        except RuntimeError:
            original = None
        set_current_profile(DEMO_PROFILE)
        try:
            with get_database(read_only=True) as db:
                return _count_transactions(db) > 0
        except DatabaseNotInitializedError:
            return False
        finally:
            # Put the process back exactly as we found it — including the case where
            # no profile was resolved yet, which would otherwise leak `demo` into
            # global state for every later caller.
            if original is None:
                clear_current_profile()
            else:
                set_current_profile(original)

    def _guard_existing(self, *, reset_confirmed: bool) -> None:
        """Verify an existing demo profile is ours and safe to rebuild.

        Refuses anything we can't prove the generator made and that holds no real
        data — the rebuild that follows destroys the database file. Reads only.
        """
        from moneybin.config import get_settings
        from moneybin.database import get_database
        from moneybin.synthetic.reset import (
            has_any_user_content,
            has_non_synthetic_data,
            has_synthetic_ground_truth,
        )

        # Ask the filesystem, not the connection. A write-mode open would silently
        # create and fully schema-initialize an empty database (only `read_only=True`
        # raises `DatabaseNotInitializedError`), so we'd guard a database we had just
        # made and then throw that whole init away in `_rebuild_database`.
        #
        # And read it read-only: a write open runs pending schema migrations, which
        # would migrate a real, schema-stale profile that merely happens to be named
        # `demo` *before* the guard below gets to refuse it. The guard only reads.
        if get_settings().database.path.exists():
            with get_database(read_only=True) as db:
                generator_made = has_synthetic_ground_truth(db)
                has_transactions = _count_transactions(db) > 0

                # What counts as "unsafe to destroy" turns entirely on whether we
                # can prove the generator made this profile.
                if generator_made:
                    # Ours. Only REAL data mixed in matters — everything the
                    # generator and the pipeline wrote is regenerated by the rebuild.
                    unsafe = has_non_synthetic_data(db)
                else:
                    # Not ours — someone else's profile that happens to be named
                    # `demo`. There is no safe table here: `app.securities`,
                    # `app.budgets`, and `app.user_categories` are all user-authored
                    # state that needs no transaction behind it, and the list grows.
                    # Refuse on any content at all rather than enumerate them;
                    # over-refusing merely declines to destroy something.
                    unsafe = has_any_user_content(db)

                if unsafe:
                    raise DemoProfileNotOursError

                # Only transactions are worth confirming away. A profile with none —
                # an empty shell, or a run that died part-way through generating and
                # left just the `synthetic.ground_truth` marker — has nothing to
                # lose, so rebuild it unprompted. Gating this on the marker instead
                # would strand a half-generated profile: the CLI's `profile_has_data`
                # check sees no transactions, so it never prompts, so
                # `reset_confirmed` is never set, so the run could never proceed.
                if has_transactions and not reset_confirmed:
                    # The CLI confirms before calling; defense in depth for the
                    # service contract.
                    raise RuntimeError(
                        f"Profile {DEMO_PROFILE!r} already has demo data; "
                        f"reset not confirmed."
                    )
        else:
            # The directory exists but was never `db init`'d — nothing to guard and
            # nothing to lose. `_rebuild_database` creates the database in `run`.
            logger.info(f"⚙️  Demo profile {DEMO_PROFILE!r} has no database yet")

    def run(
        self,
        *,
        persona: str,
        seed: int = DEMO_DEFAULT_SEED,
        years: int | None = None,
        reset_confirmed: bool = False,
    ) -> DemoResult:
        """Populate the demo profile, run the pipeline, return the first answer."""
        from moneybin.config import set_current_profile
        from moneybin.database import get_database
        from moneybin.orchestration.refresh import refresh
        from moneybin.reports._framework.catalog import get_report_catalog
        from moneybin.services.doctor_service import DoctorService
        from moneybin.services.profile_service import ProfileService
        from moneybin.synthetic.engine import GeneratorEngine
        from moneybin.synthetic.merchant_seed import seed_merchant_catalog
        from moneybin.synthetic.writer import SyntheticWriter
        from moneybin.utils.user_config import get_default_profile, set_default_profile

        # 1. Ensure the demo profile exists (with an inbox).
        #
        #    Ask the filesystem whether it already existed — never infer it from a
        #    `create()` exception. `create()` completes an *unregistered* directory
        #    in place (a bare `moneybin db init --profile demo` leaves one), so it
        #    does not raise for every pre-existing directory. The data-safety guard
        #    in step 3 must run for every one of them, registered or not: rebuilding
        #    destroys the database file.
        profiles = ProfileService()
        existed = profiles.exists(DEMO_PROFILE)

        # 2. Point the process at it so we open the right database. The PERSISTED
        #    default switch happens only after a fully successful run (step 9).
        set_current_profile(DEMO_PROFILE)

        # 3. An existing demo profile must be provably ours before we touch it.
        if existed:
            self._guard_existing(reset_confirmed=reset_confirmed)

        # The inbox lives outside the data home (~/Documents/MoneyBin by default),
        # where macOS privacy controls can deny the write. Create it before any
        # database or schema work, so a denial fails first and names the path.
        inbox_dir = profiles.ensure_inbox(DEMO_PROFILE)

        if existed:
            # Connection closed and guard cleared — safe to replace the file.
            _rebuild_database(DEMO_PROFILE)
            # A bare `db init --profile demo` (directory + database, no config.yaml)
            # lands here unregistered: `profile list` would hide it. Finish the
            # setup we promised — only now that the guard has cleared, so we never
            # scaffold a profile we then refuse.
            profiles.ensure_registered(DEMO_PROFILE)
        else:
            profiles.create(DEMO_PROFILE)
            logger.info(f"⚙️  Created demo profile {DEMO_PROFILE!r}")

        with get_database(read_only=False) as db:
            from moneybin.repositories.profile_settings_repo import ProfileSettingsRepo

            reporting_timezone = ProfileSettingsRepo(db).get_reporting_timezone()
            # 4. Generate persona data into the (now fresh) database.
            result = GeneratorEngine(persona, seed=seed, years=years).generate()
            counts = SyntheticWriter(db).write(result)
            account_count = sum(
                counts.get(k, 0) for k in ("ofx_accounts", "tabular_accounts")
            )
            txn_count = sum(
                counts.get(k, 0) for k in ("ofx_transactions", "tabular_transactions")
            )
            if account_count != len(result.accounts) or txn_count != len(
                result.transactions
            ):
                raise DemoRefreshFailedError("generated rows were not all saved")

            # One currency throughout is a fact about the sample, not a guess about
            # the user, so it is safe to set. Several currencies leave it unset:
            # those totals stay separate (multi-currency.md Requirement 5).
            from moneybin.synthetic.reset import DEMO_ACTOR

            currencies = {account.currency_code for account in result.accounts}
            if len(currencies) == 1:
                ProfileSettingsRepo(db).set_home_currency(
                    currencies.pop(), actor=DEMO_ACTOR
                )

            # 5. Transform FIRST, on its own. `refresh()` always runs its steps in
            #    canonical order (gsheet → match → transform → categorize), so a
            #    single call would run `match` before `transform` — and demo always
            #    works on a database it just rebuilt, where `prep.*`/`core.*` don't
            #    exist yet. Matching would raise CatalogException, which `refresh()`
            #    quietly treats as an expected first-load precondition, and demo
            #    would silently never match. Build the views, then match.
            #    The `gsheet` step is deliberately never requested: demo generated
            #    its own raw data and must never trigger a live external pull.
            _check_refresh(refresh(db, steps=["transform"]))

            # 6. Teach the categorization engine about the merchants this run
            #    invented. Without it the generated data matches no merchant and the
            #    profile lands 0% categorized — demo's headline promise is a
            #    *categorized* profile. Must follow the transform (`category_id`
            #    resolves against `core.dim_categories`) and precede `categorize`.
            seed_merchant_catalog(db, result)

            # 7. Now match + categorize against the built views.
            _check_refresh(refresh(db, steps=["match", "categorize"]))
            categorized_count = _count_categorized(db)

            # 8. Doctor + the one obvious answer. `full=True`: demo's dataset is
            #    small and freshly generated, so an exhaustive audit costs little —
            #    and "doctor clean" should be a guarantee, not a 1000-row sample
            #    (the default sampling would under-cover a 3-year `family` run).
            report = DoctorService(db).run_all(full=True)
            failing_names = [r.name for r in report.invariants if r.status == "fail"]
            warning_names = [r.name for r in report.invariants if r.status == "warn"]
            # Unranged (no from_date/to_date) resolves to the latest available
            # day. No display or home currency: the receipt wants each currency's
            # own totals, not a converted one (multi-currency.md Requirement 5).
            net_worth_result = get_report_catalog().execute(
                db,
                report_id="core:net_worth_currencies",
                parameters={},
                limit=None,
                display_currency=None,
                home_currency=None,
            )
            per_currency = [
                DemoCurrencySegment(
                    currency_code=row["currency_code"],
                    account_count=row["account_count"],
                    total_assets=row["total_assets"],
                    total_liabilities=row["total_liabilities"],
                    net_worth=row["net_worth"],
                )
                for row in net_worth_result.records
            ]

        # Test the segments, not the scalars: a multi-currency profile nulls the
        # scalars by design, so testing those would refuse a perfectly good run.
        # No segments at all is the real failure — the refresh produced nothing.
        if not per_currency:
            raise DemoRefreshFailedError("net worth unavailable after refresh")
        single = per_currency[0] if len(per_currency) == 1 else None

        # 9. Only now — a complete, successful run — make demo the persisted
        #    default so the next command lands on it. Report the profile we
        #    displaced: silently repointing every later command at `demo` is
        #    exactly the kind of magic that has to stay visible, and the caller
        #    needs the displaced name to offer a way back.
        #
        #    A failing doctor IS a failed run (the CLI exits 1 on it), so it must
        #    not repoint the user's default at a demo profile we just told them is
        #    broken. Leave them where they were.
        previous_default: str | None = None
        if report.failing == 0:
            displaced = get_default_profile()
            set_default_profile(DEMO_PROFILE)
            previous_default = displaced if displaced != DEMO_PROFILE else None

        logger.info(f"✅ Demo profile {DEMO_PROFILE!r} ready (seed={seed})")
        return DemoResult(
            profile=DEMO_PROFILE,
            reporting_timezone=reporting_timezone,
            persona=persona,
            seed=seed,
            account_count=account_count,
            transaction_count=txn_count,
            categorized_count=categorized_count,
            doctor_failing=report.failing,
            doctor_failing_names=failing_names,
            doctor_warning_names=warning_names,
            net_worth=single.net_worth if single else None,
            total_assets=single.total_assets if single else None,
            total_liabilities=single.total_liabilities if single else None,
            per_currency=per_currency,
            previous_default=previous_default,
            start_date=result.start_date,
            end_date=result.end_date,
            inbox_dir=inbox_dir,
        )
