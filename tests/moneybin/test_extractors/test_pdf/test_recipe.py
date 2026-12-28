"""Tests for Recipe schema + bounded executor (Req 9b)."""

from __future__ import annotations

import logging
from datetime import date

import pytest

from moneybin.extractors.pdf.recipe import (
    ExtractedRows,
    Recipe,
    UnplacedRow,
    describe_unplaced,
    execute_recipe,
)

# ---------------------------------------------------------------------------
# Test fixture factory
# ---------------------------------------------------------------------------


def _make_field(
    name: str = "amount",
    pattern: str = r"\d+\.\d{2}",
    cast: str = "decimal",
    date_format: str | None = None,
) -> dict[str, object]:
    result: dict[str, object] = {"name": name, "pattern": pattern, "cast": cast}
    if date_format is not None:
        result["date_format"] = date_format
    return result


def _make_recipe(**overrides: object) -> dict[str, object]:
    """Return a minimal valid recipe dict; callers override only what they care about."""
    base: dict[str, object] = {
        "metadata_anchors": [],
        "row_region": {"start_anchor": "TRANSACTIONS", "end_anchor": "TOTAL"},
        "row_split": r"\s{2,}",
        "fields": [
            _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
            _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
        ],
        "sign_convention": "negative_is_expense",
        "routing": "transactions",
    }
    base.update(overrides)
    return base


def _make_recipe_with_pattern(pattern: str) -> dict[str, object]:
    """Minimal recipe with one field whose pattern is under test."""
    return _make_recipe(
        fields=[_make_field("amount", pattern, "decimal")],
    )


# ---------------------------------------------------------------------------
# Validation: static bounds
# ---------------------------------------------------------------------------


def test_recipe_save_rejects_overlong_pattern() -> None:
    recipe = _make_recipe_with_pattern("a" * 300)
    with pytest.raises(ValueError, match="max_pattern_len"):
        Recipe.model_validate(recipe)


def test_recipe_save_rejects_nested_unbounded_quantifier() -> None:
    # Catastrophic-backtracking shape: (a+)+
    recipe = _make_recipe_with_pattern(r"(a+)+")
    with pytest.raises(ValueError, match="nested.*quantifier"):
        Recipe.model_validate(recipe)


def test_recipe_valid_pattern_accepts() -> None:
    # Positive path: well-formed patterns should validate without error.
    recipe = _make_recipe_with_pattern(r"-?\d{1,10}\.\d{2}")
    result = Recipe.model_validate(recipe)
    assert result.fields[0].pattern == r"-?\d{1,10}\.\d{2}"


def test_recipe_rejects_nested_star_quantifier() -> None:
    # (X*)+ is equally catastrophic as (X+)+
    recipe = _make_recipe_with_pattern(r"(a*)+")
    with pytest.raises(ValueError, match="nested.*quantifier"):
        Recipe.model_validate(recipe)


def test_recipe_save_bounds_apply_to_row_split() -> None:
    # row_split is also executed against document text — same bounds must apply.
    recipe = _make_recipe(row_split=r"(a+)+")
    with pytest.raises(ValueError, match="row_split"):
        Recipe.model_validate(recipe)


def test_recipe_rejects_uncompilable_field_pattern() -> None:
    # Passes the length + nested-quantifier bounds but isn't a compilable regex
    # — must be rejected at validation, not left to raise deep in execute_recipe.
    recipe = _make_recipe_with_pattern("(unterminated")
    with pytest.raises(ValueError, match="invalid regex"):
        Recipe.model_validate(recipe)


def test_recipe_rejects_uncompilable_row_split() -> None:
    recipe = _make_recipe(row_split="[")  # unterminated character class
    with pytest.raises(ValueError, match="invalid regex"):
        Recipe.model_validate(recipe)


def test_recipe_accepts_anchor_with_regex_metacharacters() -> None:
    # Anchors are matched literally (str.find), NOT compiled as regexes, so a
    # special-char anchor like "Balance ($)" must validate fine.
    recipe = _make_recipe(
        row_region={"start_anchor": "Balance ($)", "end_anchor": "Total ["}
    )
    result = Recipe.model_validate(recipe)
    assert result.row_region.start_anchor == "Balance ($)"


def test_recipe_model_dump_round_trips() -> None:
    raw = _make_recipe()
    r1 = Recipe.model_validate(raw)
    dumped = r1.model_dump()
    r2 = Recipe.model_validate(dumped)
    assert r1 == r2


def test_recipe_saved_before_sign_ratified_defaults_to_unratified() -> None:
    """Recipes already in app.pdf_formats predate the field — they must still load.

    ``extraction_recipe`` is a JSON blob, so the field is additive with a default
    and needs no migration. This pins that: a recipe dict with no ``sign_ratified``
    key validates, and defaults to False — the safe side, where the replay guard
    still applies. A future ``extra="forbid"`` or a non-defaulted field would break
    every saved format on upgrade, and this is what would catch it.
    """
    legacy = _make_recipe()
    assert "sign_ratified" not in legacy

    recipe = Recipe.model_validate(legacy)

    assert recipe.sign_ratified is False


# ---------------------------------------------------------------------------
# Executor: timeout (dynamic bound)
# ---------------------------------------------------------------------------


def test_executor_drops_rows_when_pattern_times_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The TimeoutError-catch branch drops the offending row and returns cleanly.

    The `regex` package raises TimeoutError when wall-clock timeout is exceeded.
    We can't reliably reproduce a real ReDoS in-process (the regex engine
    optimizes most known shapes), so we patch fullmatch to raise TimeoutError
    directly — proving the executor handles the bound enforcement path.
    """
    recipe = Recipe.model_validate(
        _make_recipe(
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": "TOTAL"},
            row_split=r"\s{2,}",
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    text = "TRANSACTIONS\n01/15/2024  -4.50\nTOTAL"

    def _raise_timeout(*_args: object, **_kwargs: object) -> None:
        raise TimeoutError("simulated pattern timeout")

    monkeypatch.setattr("moneybin.extractors.pdf.recipe._re.fullmatch", _raise_timeout)
    result = execute_recipe(recipe, text)

    # Row dropped (fullmatch raised) but executor returned cleanly — no hang,
    # no uncaught exception. This is the Phase 2b safety contract.
    assert isinstance(result, ExtractedRows)
    assert result.rows == []


def test_executor_rejects_unsupported_number_format() -> None:
    # Only "us" is honoured by _cast today; fail loud rather than silently mis-parse.
    recipe = Recipe.model_validate(_make_recipe(number_format="european"))
    with pytest.raises(NotImplementedError, match="european"):
        execute_recipe(recipe, "")


# ---------------------------------------------------------------------------
# Executor: extraction correctness
# ---------------------------------------------------------------------------


_STATEMENT_TEXT = """\
Account Summary
TRANSACTIONS
01/15/2024  Coffee Shop       -4.50
01/16/2024  Paycheck        1500.00
TOTAL
"""


def test_executor_extracts_valid_rows() -> None:
    """Executor parses a simple two-column statement region into structured rows."""
    recipe = Recipe.model_validate(
        _make_recipe(
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": "TOTAL"},
            row_split=r"\s{2,}",
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("description", r".+", "str"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    result = execute_recipe(recipe, _STATEMENT_TEXT)
    assert len(result.rows) == 2
    amounts = [str(r["amount"]) for r in result.rows]
    assert "-4.50" in amounts
    assert "1500.00" in amounts


def test_executor_drops_rows_with_wrong_field_count() -> None:
    """Lines whose cell count != field count are silently dropped."""
    text = "TRANSACTIONS\nonly_one_cell\n01/15/2024  valid      -4.50\nTOTAL"
    recipe = Recipe.model_validate(
        _make_recipe(
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": "TOTAL"},
            row_split=r"\s{2,}",
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("desc", r".+", "str"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    result = execute_recipe(recipe, text)
    assert len(result.rows) == 1


def test_executor_decimal_cast_strips_dollar_sign() -> None:
    """Amount pattern emits $1,500.00 → _cast must strip both , and $."""
    text = "TRANSACTIONS\n01/15/2024  $1,500.00\nTOTAL"
    recipe = Recipe.model_validate(
        _make_recipe(
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": "TOTAL"},
            row_split=r"\s{2,}",
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("amount", r"-?\$?[\d,]+\.\d{2}", "decimal"),
            ],
        )
    )
    result = execute_recipe(recipe, text)
    assert len(result.rows) == 1
    assert str(result.rows[0]["amount"]) == "1500.00"


def test_cast_decimal_handles_empty_string() -> None:
    """Direct unit test on _cast — empty string returns Decimal(0)."""
    from decimal import Decimal

    from moneybin.extractors.pdf.recipe import (  # type: ignore[attr-defined]
        FieldExtraction,
        _cast,  # pyright: ignore[reportPrivateUsage] -- intentional cast contract probe
    )

    fld = FieldExtraction(name="amount", pattern=r".*", cast="decimal")
    assert _cast(fld, "") == Decimal("0")


# ---------------------------------------------------------------------------
# Year-less date resolution (_resolve_yearless_date)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw", "period", "expected"),
    [
        # Cycle crosses year-end: the two period years both resolve the row.
        ("12/26", (date(2024, 12, 23), date(2025, 1, 22)), date(2024, 12, 26)),
        ("01/15", (date(2024, 12, 23), date(2025, 1, 22)), date(2025, 1, 15)),
        # Cycle within ONE calendar year, row just BEFORE it (posted-date drift
        # across the year boundary): must resolve to the PRIOR year, not this one.
        # The period offers only 2025 as a period year, so without an adjacent-year
        # candidate this silently stored 2025-12-31 — ~a year late.
        ("12/31", (date(2025, 1, 1), date(2025, 1, 31)), date(2024, 12, 31)),
        # Cycle within one year, row just AFTER it → the following year.
        ("01/02", (date(2024, 12, 1), date(2024, 12, 31)), date(2025, 1, 2)),
        # A late-posted charge, 65 and then exactly 90 days before the cycle.
        ("11/28", (date(2025, 2, 1), date(2025, 2, 28)), date(2024, 11, 28)),
        ("11/03", (date(2025, 2, 1), date(2025, 2, 28)), date(2024, 11, 3)),
        # Exactly 45 days after the cycle, the last accepted day on that side.
        ("04/14", (date(2025, 2, 1), date(2025, 2, 28)), date(2025, 4, 14)),
    ],
)
def test_resolve_yearless_date_brackets_year_including_adjacent(
    raw: str,
    period: tuple[date, date],
    expected: date,
) -> None:
    """A year-less MM/DD row resolves via the billing period, adjacent years included.

    The within-window year wins when the date lands inside the cycle; a date that
    drifts just past a year boundary falls back to the closest year — which may be
    the period's adjacent year, not one of its two endpoints.
    """
    from moneybin.extractors.pdf.recipe import (
        _resolve_yearless_date,  # pyright: ignore[reportPrivateUsage] -- year-bracket probe
    )

    assert _resolve_yearless_date(raw, "%m/%d", period) == expected


def test_resolve_yearless_date_rejects_far_out_of_period_date() -> None:
    """A MM/DD far outside the billing cycle is an anomaly — reject, don't guess.

    The out-of-window fallback tolerates a few days of posting drift, but a date
    months from the cycle (an OCR garble or a misparsed line) has no correct year.
    Reconciliation can't catch a wrong year (it sums amounts, never validates
    dates), so the resolver refuses rather than silently assign an arbitrary one —
    the row then fails to cast and the statement routes to seed.
    """
    from moneybin.extractors.pdf.recipe import (
        _resolve_yearless_date,  # pyright: ignore[reportPrivateUsage] -- drift-bound probe
    )

    period = (date(2025, 1, 1), date(2025, 1, 31))
    with pytest.raises(ValueError, match="outside the billing period"):
        _resolve_yearless_date("06/15", "%m/%d", period)  # ~5 months out


@pytest.mark.parametrize(
    ("raw", "drift"),
    [
        ("11/02", 91),  # before the cycle, where 90 is the last accepted day
        ("04/15", 46),  # after the cycle, where 45 is the last accepted day
    ],
)
def test_resolve_yearless_date_rejects_just_past_the_drift_bound(
    raw: str, drift: int
) -> None:
    """Each side of the cycle refuses the first day past its own bound."""
    from moneybin.extractors.pdf.recipe import (
        _resolve_yearless_date,  # pyright: ignore[reportPrivateUsage] -- drift-bound probe
    )

    period = (date(2025, 2, 1), date(2025, 2, 28))
    with pytest.raises(ValueError, match=f"{drift} days outside the billing period"):
        _resolve_yearless_date(raw, "%m/%d", period)


def test_execute_recipe_does_not_rejoin_when_two_fields_are_text() -> None:
    """With two text fields, which one a surplus cell belongs to is a guess."""
    recipe = Recipe.model_validate(
        _make_recipe(
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("merchant", r".+", "str"),
                _make_field("detail", r".+", "str"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    text = "\n".join([
        "TRANSACTIONS",
        "01/15/2024  SAMPLE  REF A  4.50",
        "01/16/2024  SAMPLE  VENDOR  REF B  5.50",
        "TOTAL",
    ])

    assert [r["detail"] for r in execute_recipe(recipe, text).rows] == ["REF A"]


def test_resolve_yearless_date_resolves_leap_day() -> None:
    """A 02/29 transaction resolves in a leap year, not strptime's non-leap 1900.

    Parsing "02/29" against "%m/%d" alone defaults to year 1900 (not a leap year)
    and raises before any candidate year is tried; the leap-safe parse extracts
    month/day first, then brackets the real (leap) year from the period.
    """
    from moneybin.extractors.pdf.recipe import (
        _resolve_yearless_date,  # pyright: ignore[reportPrivateUsage] -- leap-day probe
    )

    period = (date(2024, 2, 1), date(2024, 2, 29))  # 2024 is a leap year
    assert _resolve_yearless_date("02/29", "%m/%d", period) == date(2024, 2, 29)


def test_execute_recipe_raises_on_unresolvable_yearless_row() -> None:
    """A year-less row with no capturable period fails the whole extraction.

    Rather than silently skip the row (risking a net-zero silent loss), the
    executor raises YearlessDateError so the caller can route to seed/bridge
    instead of importing a partial ledger.
    """
    from moneybin.extractors.pdf.recipe import YearlessDateError

    recipe = Recipe.model_validate(
        _make_recipe(
            metadata_anchors=[],  # decline metadata capture → no period available
            fields=[
                _make_field("date", r"\d{2}/\d{2}", "date", "%m/%d"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    text = "\n".join(["TRANSACTIONS", "12/26   -100.00", "TOTAL"])

    with pytest.raises(YearlessDateError):
        execute_recipe(recipe, text)


def test_execute_recipe_resolves_yearless_year_from_declared_period_anchors() -> None:
    """A recipe's own period anchors let execute_recipe resolve year-less rows.

    This is the bridge's durable capability: an agent that declares
    period_start/period_end anchors for a non-default cycle label ("Cycle …" here,
    which DEFAULT_ANCHORS don't recognise) gets its MM/DD rows bracketed to full
    dates, so a year-less statement imports instead of dead-ending in a seed.
    """
    from decimal import Decimal

    recipe = Recipe.model_validate(
        _make_recipe(
            metadata_anchors=[
                _make_field("period_start", r"Cycle\s+(\d{2}/\d{2}/\d{2})", "date"),
                _make_field(
                    "period_end",
                    r"Cycle\s+\d{2}/\d{2}/\d{2}\s*-\s*(\d{2}/\d{2}/\d{2})",
                    "date",
                ),
            ],
            fields=[
                _make_field("date", r"\d{2}/\d{2}", "date", "%m/%d"),
                _make_field("description", r".+", "str"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    text = "\n".join([
        "Cycle 12/23/24 - 01/22/25",  # a non-default period label the agent read
        "TRANSACTIONS",
        "12/26   PAYMENT THANK YOU   -100.00",
        "01/15   BOOKSTORE   40.00",
        "TOTAL",
    ])

    result = execute_recipe(recipe, text)

    # The cycle crosses year-end, so 12/xx → opening year, 01/xx → closing year.
    assert [(r["date"], r["amount"]) for r in result.rows] == [
        (date(2024, 12, 26), Decimal("-100.00")),
        (date(2025, 1, 15), Decimal("40.00")),
    ]


def test_missing_end_anchor_does_not_warn(caplog: pytest.LogCaptureFixture) -> None:
    """The end-anchor fallback fires routinely — it must not log at WARNING.

    auto-derive defaults end_anchor to "Total:", but most real statements use
    "Totals"/"TOTAL"/none, so this fallback fires on virtually every successful
    import. Logging it at WARNING trains operators to ignore real warnings.
    A missing START anchor is different — that one is genuinely misconfigured
    and must keep warning.
    """
    from moneybin.extractors.pdf.recipe import (
        RegionAnchors,
        _carve_region,  # pyright: ignore[reportPrivateUsage]
    )

    anchors = RegionAnchors(start_anchor="ACTIVITY", end_anchor="Total:")
    text = "preamble\nACTIVITY\n01/05   COFFEE   25.00\n"

    with caplog.at_level(logging.DEBUG):
        _, carved = _carve_region(text, anchors)

    assert "COFFEE" in carved
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert warnings == [], f"routine end-anchor fallback logged at WARNING: {warnings}"


def test_missing_start_anchor_still_warns(caplog: pytest.LogCaptureFixture) -> None:
    """A missing start anchor means a misconfigured recipe — keep it at WARNING."""
    from moneybin.extractors.pdf.recipe import (
        RegionAnchors,
        _carve_region,  # pyright: ignore[reportPrivateUsage]
    )

    anchors = RegionAnchors(start_anchor="NO_SUCH_HEADER", end_anchor="Total:")

    with caplog.at_level(logging.DEBUG):
        _carve_region("some text\n", anchors)

    assert [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert "NO_SUCH_HEADER" not in caplog.text  # an anchor is statement text


# ---------------------------------------------------------------------------
# Rows the layout cannot place
# ---------------------------------------------------------------------------


def _place(
    *lines: str, yearless: bool = False, end_anchor: str = "TOTAL"
) -> ExtractedRows:
    """Run a Date/Description/Amount recipe over *lines*, all on page 2."""
    date_field = (
        _make_field("date", r"\d{2}/\d{2}", "date", "%m/%d")
        if yearless
        else _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y")
    )
    recipe = Recipe.model_validate(
        _make_recipe(
            metadata_anchors=None,
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": end_anchor},
            fields=[
                date_field,
                _make_field("desc", r".+", "str"),
                _make_field("amount", r"-?\d+\.\d{2}", "decimal"),
            ],
        )
    )
    text = [
        "Opening/Closing Date   01/01/25 - 01/31/25",
        "TRANSACTIONS",
        *lines,
    ]
    return execute_recipe(
        recipe, "\n".join(text), [(1, 1), *((2, n) for n in range(1, len(text)))]
    )


@pytest.mark.parametrize(
    ("line", "cause"),
    [
        ("01/05/2025  SHOP  4.50  99.10", "more columns than the layout has"),
        ("01/05/2025 SHOP 4.50", "fewer columns than the layout has"),
        ("01/05/2025  1234  4.50 9.00", "a value does not match the layout"),
        ("01/05/2025  SHOP  4.50 CR", "a value does not match the layout"),
        ("01/05/2025  SHOP  ($4.50)", "a value does not match the layout"),
        ("01/05/2025  SHOP  4.50-", "a value does not match the layout"),
        ("01/05/2025  SHOP  $4", "a value does not match the layout"),
        ("13/05/2025  SHOP  4.50", "a value does not match the layout"),
        ("2025-01-05  SHOP  4.50", "a value does not match the layout"),
        ("Jan 5  SHOP  4.50", "a value does not match the layout"),
        ("01/05/2025  TOTAL SHOP  4.50", "cut off where the layout ends the table"),
    ],
)
def test_an_unplaceable_row_is_recorded_with_its_position(
    line: str, cause: str
) -> None:
    result = _place("01/04/2025  CAFE  -1.00", line)

    assert [(r.page, r.line, r.cause) for r in result.unplaced] == [(2, 3, cause)]
    assert len(result.rows) == 1
    assert result.rows_read == 2


@pytest.mark.parametrize(
    "line",
    [
        "06/15  SHOP  4.50",  # far outside the period
        "13/45  SHOP  4.50",  # not a date in any year
        "13/45  SHOP  EXTRA  4.50",  # wide, but not readably out of period
    ],
)
def test_an_unplaceable_yearless_date_is_recorded(line: str) -> None:
    result = _place("01/04  CAFE  -1.00", line, yearless=True)

    assert [(r.page, r.line, r.cause) for r in result.unplaced] == [
        (2, 3, "the date does not fit the statement period")
    ]


@pytest.mark.parametrize(
    "line",
    [
        "Page 2 of 3",
        "Fees charged this year  4.50",  # no date
        "01/05/2025  Thank you for your business",  # no amount
        "01/05/2025  PROMO  RATE  4.99%",
        "06/15/2025  CERTIFICATE  MATURES SOON  500.00",  # wide, out of period
        "06/15/2025  PROMO  4.99%  500.00",
        "06/15  PROMO  4.99%  500.00",
    ],
)
def test_a_line_that_is_not_a_transaction_is_still_skipped(line: str) -> None:
    result = _place("01/04/2025  CAFE  -1.00", line)

    assert result.unplaced == ()
    assert len(result.rows) == 1


@pytest.mark.parametrize(
    "line",
    [
        "01/15/2025  950.00",
        "01/15  950.00  01/20  1,100.00",
        "01/15/2025  $950.00  ($5.00)  4.50 CR",
        "Jan 15, 2025  950.00",
        "01/15/2025  Balance Forward  $ 950.00",
        "01/15/2025 BALANCE FORWARD 950.00",
        "01/01/2025  Opening Balance  40.00  950.00",
        "01/01/2025 beginning balance: $950.00",
        "01/31/2025 Closing Balance ........ 950.00",
        "01/31/2025 Ending Balance as of 01/31/2025: 950.00",
        "01/01/2025 Previous Balance 950.00",
        "01/31/2025 New Balance 950.00",
        "01/15/2025 Daily Balance 950.00",
        "01/31/2025 Statement Balance 950.00",
        "01/31/2025 Available Balance 950.00",
        "01/31/2025 Ledger Balance 950.00",
        "01/31/2025 Account Balance 950.00",
        "01/31/2025 Total Balance 950.00",
        "01/31/2025 Average Daily Balance 950.00",
        "01/01/2025 Balance Fwd 950.00",
        "01/01/2025 Brought Forward 950.00",
        "01/31/2025 Carried Forward 950.00",
        "01/31/2025 Balance on 01/31/2025 950.00",
        "01/01/2025 Beginning Bal. 950.00",
        "01/01/2025 Balance last statement 950.00",
        "13/45  Balance Forward  950.00",
    ],
)
@pytest.mark.parametrize("end_anchor", ["TOTAL", "Balance"])
def test_a_balance_line_the_layout_cannot_place_is_skipped(
    line: str, end_anchor: str
) -> None:
    result = _place("01/04/2025  CAFE  -1.00", line, end_anchor=end_anchor)

    assert result.unplaced == ()
    assert len(result.rows) == 1


@pytest.mark.parametrize("line", ["06/15  Balance Forward  9.00", "13/45  4.50  9.00"])
def test_a_balance_line_refused_only_for_its_date_is_skipped(line: str) -> None:
    result = _place("01/04  CAFE  -1.00", line, yearless=True)

    assert result.unplaced == ()


@pytest.mark.parametrize(
    "line",
    [
        "01/15/2025 1234 50.00",  # a check number
        "01/15/2025  1234  50.00  950.00",
        "01/21/2025 New Balance Store 9.00",
        "01/21/2025 New Balance 574 9.00",
        "01/21/2025 Balance Transfer 9.00",
        "01/21/2025 Balance Forward Fee 9.00",
        "01/21/2025 Statement Fee 9.00",
        "01/21/2025 Fast Forward 9.00",
        "01/21/2025 4.99% 9.00",
        "01/21/2025 FEE 9.00",
    ],
)
def test_any_other_word_or_number_keeps_a_line_a_transaction(line: str) -> None:
    result = _place("01/04/2025  CAFE  -1.00", line)

    assert [(r.page, r.line) for r in result.unplaced] == [(2, 3)]


def test_a_balance_line_one_amount_short_of_the_layout_is_skipped() -> None:
    """With amount and balance columns, a balance line prints only the balance."""
    money = r"-?[\d,]+\.\d{2}"
    recipe = Recipe.model_validate(
        _make_recipe(
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                _make_field("desc", r".+", "str"),
                _make_field("amount", money, "decimal"),
                _make_field("balance", money, "decimal"),
            ]
        )
    )
    text = [
        "TRANSACTIONS",
        "01/01/2025  Balance Forward  1,000.00",
        "01/04/2025  CAFE  -1.00  999.00",
        "01/05/2025  SHOP  998.00",  # the same width, but a transaction
    ]

    result = execute_recipe(recipe, "\n".join(text), [(1, n) for n in range(1, 5)])

    from decimal import Decimal

    # SHOP is read as a row that prints no balance, never skipped.
    assert [(r["desc"], r["amount"], r["balance"]) for r in result.rows] == [
        ("CAFE", Decimal("-1.00"), "999.00"),
        ("SHOP", Decimal("998.00"), ""),
    ]
    assert result.unplaced == ()


def _balance_recipe(*middle: tuple[str, str]) -> Recipe:
    money = r"-?[\d,]+\.\d{2}"
    return Recipe.model_validate(
        _make_recipe(
            fields=[
                _make_field("date", r"\d{2}/\d{2}/\d{4}", "date", "%m/%d/%Y"),
                *(
                    _make_field(name, money if cast == "decimal" else r".+", cast)
                    for name, cast in middle
                ),
                _make_field("Balance", r".+", "str"),
            ]
        )
    )


def test_a_blank_balance_without_a_text_column_keeps_its_row() -> None:
    recipe = _balance_recipe(("amount", "decimal"))
    text = "TRANSACTIONS\n01/04/2025  -1.00  999.00\n01/05/2025  -2.00"

    result = execute_recipe(recipe, text, [(1, n) for n in range(1, 4)])

    assert [r["Balance"] for r in result.rows] == ["999.00", ""]


def test_an_amount_in_a_text_column_is_not_read_as_a_blank_balance() -> None:
    """The missing cell is the reference, so the balance would become the amount."""
    recipe = _balance_recipe(
        ("desc", "str"), ("reference", "str"), ("amount", "decimal")
    )
    text = "TRANSACTIONS\n01/04/2025  CAFE  -1.00  999.00"

    result = execute_recipe(recipe, text, [(1, 1), (1, 2)])

    assert result.rows == []
    assert [u.cause for u in result.unplaced] == ["fewer columns than the layout has"]


def test_a_placed_balance_line_still_loads() -> None:
    result = _place("01/15/2025  Balance Forward  950.00")

    assert len(result.rows) == 1


def test_a_dated_closing_balance_line_ends_the_table() -> None:
    """The end anchor names this line, so it is not a row the table lost."""
    result = _place(
        "01/04/2025  CAFE  -1.00",
        "01/31/2025  Ending Balance  99.00",
        end_anchor="Ending Balance",
    )

    assert result.unplaced == ()
    assert len(result.rows) == 1


_DATE = _make_field("date", r"\d{2}/\d{2}", "date", "%m/%d")
_DESC = _make_field("desc", r".+", "str")
_AMOUNT = _make_field("amount", r"-?\d+(?:\.\d{2})?", "decimal")


@pytest.mark.parametrize(
    ("fields", "line"),
    [
        ([_DATE, _AMOUNT, _DESC], "06/15  9.00  Lost"),
        ([_DATE, _DESC, _AMOUNT, _make_field("ref", r"\w+", "str")], None),
        ([_DATE, _DESC, _AMOUNT], "13/45  Lost  9"),
        # An amount the layout cannot read, away from the end of the line.
        ([_DATE, _AMOUNT, _DESC], "06/15  $9.00  Lost"),
        ([_DATE, _AMOUNT, _DESC], "06/15  (9.00)  Lost"),
        ([_DATE, _AMOUNT, _DESC], "06/15  9.00 CR  Lost"),
        ([_DATE, _AMOUNT, _DESC], "13/45  US$9  Lost"),
        ([_DATE, _AMOUNT, _DESC], "13/45  USD9.00  Lost"),
        ([_DATE, _AMOUNT, _DESC], "13/45  eur9.00  Lost"),
        ([_DATE, _AMOUNT, _DESC], "06/15  USD9.00  Lost"),
    ],
)
def test_a_row_refused_only_for_its_date_need_not_end_in_an_amount(
    fields: list[dict[str, object]], line: str | None
) -> None:
    recipe = Recipe.model_validate(_make_recipe(metadata_anchors=None, fields=fields))
    text = [
        "Opening/Closing Date   01/01/25 - 01/31/25",
        "TRANSACTIONS",
        line or "06/15  Lost  9.00  R3A",
    ]

    result = execute_recipe(recipe, "\n".join(text), [(1, 1), (2, 1), (2, 2)])

    assert [(r.page, r.line, r.cause) for r in result.unplaced] == [
        (2, 2, "the date does not fit the statement period")
    ]


@pytest.mark.parametrize("period", ["01/01/25 - 01/31/25", "not printed"])
@pytest.mark.parametrize(
    "line",
    [
        "06/15  Rate change notice  see page 3",
        "13/45  Form  number  only",  # wide
        "06/15  Rate change to 4.99%  see page 3",
        "06/15  Rate change on 21.01.2025  see page 3",
        "13/45  $9.00  Balance Forward",
    ],
)
def test_a_note_with_a_yearless_date_is_not_a_row(line: str, period: str) -> None:
    recipe = Recipe.model_validate(
        _make_recipe(metadata_anchors=None, fields=[_DATE, _DESC, _AMOUNT])
    )
    text = f"Opening/Closing Date   {period}\nTRANSACTIONS\n{line}"

    result = execute_recipe(recipe, text, [(1, 1), (2, 1), (2, 2)])

    assert result.unplaced == ()


@pytest.mark.parametrize(
    "line",
    [
        "01/21/2025  New Balance Store  9.00",
        "01/21/2025  New Balance 574  9.00",
        "01/21/2025  New Balance",
    ],
)
def test_a_row_that_starts_with_the_balance_anchor_is_not_a_closing_line(
    line: str,
) -> None:
    result = _place("01/04/2025  CAFE  -1.00", line, "9.00", end_anchor="New Balance")

    # Without an amount the line is no transaction, so nothing is recorded.
    expected = [(2, 3)] if line.endswith("9.00") else []
    assert [(r.page, r.line) for r in result.unplaced] == expected


@pytest.mark.parametrize("amount", ["$1,234.56", "-$5.00", "($5.00)", ": 5.00 CR"])
def test_a_closing_balance_line_may_print_its_amount_any_way(amount: str) -> None:
    result = _place(
        "01/04/2025  CAFE  -1.00",
        f"01/31/2025  New Balance  {amount}",
        end_anchor="New Balance",
    )

    assert result.unplaced == ()


@pytest.mark.parametrize(
    ("pattern", "date_format", "line"),
    [
        (r"\d{4}/\d{2}/\d{2}", "%Y/%m/%d", "2025/01/21 Lost 9.00"),
        (r"^\d{4}/\d{2}/\d{2}$", "%Y/%m/%d", "2025/01/21 Lost 9.00"),
        (r"\d{2}\.\d{2}\.\d{4}", "%d.%m.%Y", "21.01.2025 Lost 9.00"),
        (r"\d{2}/\d{2}", "%m/%d", "01/21* Lost 9.00"),
        (r"\d{2}/\d{2}\*?", "%m/%d", "01/21*  Lost  9.00"),
        (r"\d{4}/\d{2}/\d{2}", "%Y/%m/%d", "2025/13/45  Lost  9.00"),
    ],
)
def test_a_line_that_opens_with_the_layouts_own_date_is_a_row(
    pattern: str, date_format: str, line: str
) -> None:
    result = _place_dated(pattern, date_format, line)

    assert [(r.page, r.line) for r in result.unplaced] == [(2, 2)]


@pytest.mark.parametrize(
    ("pattern", "line"),
    [
        (r"\d{4}/\d{2}/\d{2}", "2025/06/15  PROMO  4.99%  500.00"),  # wide, out
        (r"\d{4}/\d{2}/\d{2}", "2025/01/31  TOTAL  500.00"),
        (r".+", "Total Fees 4.50"),
        (r"\S+", "Fees charged this year 4.50"),
    ],
)
def test_the_layouts_own_date_does_not_turn_other_lines_into_rows(
    pattern: str, line: str
) -> None:
    end_anchor = "Ending Balance"
    line = line.replace("TOTAL", end_anchor)

    result = _place_dated(pattern, "%Y/%m/%d", line, end_anchor=end_anchor)

    assert result.unplaced == ()


def _place_dated(
    pattern: str, date_format: str, line: str, end_anchor: str = "TOTAL"
) -> ExtractedRows:
    """Run a recipe with its own date pattern over one line, at page 2, line 2."""
    recipe = Recipe.model_validate(
        _make_recipe(
            metadata_anchors=None,
            row_region={"start_anchor": "TRANSACTIONS", "end_anchor": end_anchor},
            fields=[_make_field("date", pattern, "date", date_format), _DESC, _AMOUNT],
        )
    )
    text = f"Opening/Closing Date   01/01/25 - 01/31/25\nTRANSACTIONS\n{line}"
    return execute_recipe(recipe, text, [(1, 1), (2, 1), (2, 2)])


def test_a_field_that_times_out_says_so(monkeypatch: pytest.MonkeyPatch) -> None:
    def _raise_timeout(*_args: object, **_kwargs: object) -> None:
        raise TimeoutError("simulated pattern timeout")

    monkeypatch.setattr("moneybin.extractors.pdf.recipe._re.fullmatch", _raise_timeout)

    result = _place("01/05/2025  SHOP  4.50")

    assert [r.cause for r in result.unplaced] == ["the line took too long to read"]


def test_describe_unplaced_names_five_rows_and_counts_the_rest() -> None:
    rows = [
        UnplacedRow(page=1, line=n, cause="fewer columns than the layout has")
        for n in range(1, 8)
    ]

    text = describe_unplaced(rows, 9)

    assert text.startswith(
        "7 of 9 rows could not be placed "
        "(page 1, line 1: fewer columns than the layout has; page 1, line 2:"
    )
    assert text.endswith(
        "page 1, line 5: fewer columns than the layout has; and 2 more)"
    )


@pytest.mark.parametrize("raw", ["13/45", "02/30", "06/15"])
def test_yearless_date_error_never_quotes_the_date(raw: str) -> None:
    from moneybin.extractors.pdf.recipe import (
        YearlessDateError,
        _resolve_yearless_date,  # pyright: ignore[reportPrivateUsage] -- message probe
    )

    with pytest.raises(YearlessDateError) as excinfo:
        _resolve_yearless_date(raw, "%m/%d", (date(2025, 1, 1), date(2025, 1, 31)))

    assert raw not in str(excinfo.value)
    assert excinfo.value.__cause__ is None
    assert excinfo.value.__suppress_context__ or excinfo.value.__context__ is None
