"""The CLI's text renderers — one way to print each shape of result.

Three renderers cover every text branch in the CLI, per
`docs/specs/cli-output-coherence.md` requirements 1-5:

- :func:`render_rows` — a collection of records, to **stdout**.
- :func:`render_summary` — a labelled scalar block, to **stdout**.
- :func:`render_note` — an informational status line, to **stderr**, silenced
  by ``-q``.

Rows and summaries are the answer the user asked for, so neither renderer
accepts a ``quiet`` parameter at all: there is no way to route a result through
this module and have it suppressed (requirement 5).

This is deliberately not a pluggable formatter registry. The abstraction exists
to remove ambiguity about which shape to use, not to add flexibility.

Rich is imported inside the functions that need it, per `cli.md` cold-start
hygiene — importing this module must stay cheap enough for `--help`.
"""

from __future__ import annotations

import os
import re
import sys
import textwrap
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from enum import StrEnum
from itertools import accumulate
from typing import TYPE_CHECKING, cast

import typer

if TYPE_CHECKING:
    from rich.console import RenderableType

    from moneybin.cli.terminal import TerminalPolicy
    from moneybin.privacy.taxonomy import DataClass
    from moneybin.reports._framework.contract import MoneyKind, Polarity

__all__ = [
    "UNCATEGORIZED_LABEL",
    "ColumnView",
    "InferredColumns",
    "Money",
    "MoneyWithCurrency",
    "Placeholder",
    "Style",
    "color_enabled",
    "build_rows",
    "build_summary",
    "build_next_step",
    "compose_human_result",
    "column_view",
    "format_money",
    "format_instant",
    "format_percent",
    "infer_columns",
    "render_human_text",
    "render_note",
    "render_rows",
    "render_summary",
]

MINUS = "\N{MINUS SIGN}"
"""U+2212, not the hyphen-minus.

The design system's ``Amount`` component signs money with this glyph; matching
it keeps a CLI amount and a web amount the same string.
"""

_TERMINAL_ESCAPE = re.compile(
    r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|.)"
)
_NUMBER = re.compile(r"-?(?:\d[\d,]*(?:\.\d+)?|\d+(?:\.\d+)?[eE][+-]?\d+)")
_TERMINAL_CONTROL = re.compile(r"[\x00-\x09\x0b-\x1f\x7f-\x9f]")


class Style(StrEnum):
    """The CLI's semantic colour palette — declared once (requirement 36).

    Members name a *meaning*; values are the Rich style that carries it. No
    command or renderer branch writes a colour literal inline, so verifying
    requirement 14 ("a magnitude is never green") means reading this table
    rather than auditing every call site, and a colourblind-safe variant is a
    one-file change.

    The values are terminal palette names rather than the design system's
    ``--pos-income`` / ``--neg-expense`` hexes on purpose. Those tokens come in
    a dark pair and a light pair, and a terminal does not tell us which
    background it is painting on: #45B27B clears the contrast floor on the dark
    theme's ground and falls under it on paper, and #157A52 does the reverse.
    A palette name resolves to whatever the user configured, which is legible
    against their own background by construction. Colour is redundant with the
    sign glyph either way (requirement 14), so fidelity is the cheaper thing to
    trade.
    """

    POSITIVE = "green"
    NEGATIVE = "red"
    WARNING = "yellow"
    HIERARCHY = "bold"
    CONTEXT = "dim"
    ACTION = "cyan"
    NEUTRAL = ""


@dataclass(frozen=True, slots=True)
class Money:
    """How one column's amounts are rendered and coloured.

    ``kind`` is declared per column by whoever knows what the number means; the
    renderer never infers it from the value (requirement 12). ``polarity`` says
    which direction is the good one for a ``delta``, and is meaningless for the
    other three kinds.
    """

    kind: MoneyKind
    polarity: Polarity | None = None

    def __post_init__(self) -> None:
        """Reject a delta with no polarity rather than pick a direction for it.

        A delta's whole purpose is the direction it reports, and which
        direction is *good* is not derivable from the number: +312.50 of
        `mom_delta` is spending rising, while +312.50 of an income delta is
        earnings rising. Defaulting would paint one of those the wrong colour
        silently, so the declaration is required where it is load-bearing.
        """
        if self.kind == "delta" and self.polarity is None:
            raise ValueError("a delta column must declare its polarity")

    def style_for(self, value: object) -> Style:
        """Return the colour this value earns under this column's declaration.

        Requirement 14: colour reads the kind plus the value, never the value
        alone. Colouring on the raw sign would render `SUM(ABS(amount))`
        spending as income and invert the meaning of a rising delta.
        """
        amount = _as_decimal(value)
        if amount is None or not amount:
            return Style.NEUTRAL
        rising = amount > 0
        if self.kind == "flow":
            return Style.POSITIVE if rising else Style.NEGATIVE
        if self.kind == "delta":
            good = rising if self.polarity == "income" else not rising
            return Style.POSITIVE if good else Style.NEGATIVE
        # `magnitude` is positive by construction — its polarity is carried by
        # the column, not the value — and `balance` is a position rather than a
        # movement. Neither has a direction to signal, and colouring a
        # magnitude on its sign is exactly the green-spending bug.
        return Style.NEUTRAL


@dataclass(frozen=True, slots=True)
class MoneyWithCurrency:
    """A monetary value and its normalized currency, rendered atomically."""

    amount: object
    currency: str


def format_money(value: object, kind: MoneyKind, *, minus: str = MINUS) -> str:
    """Stringify one amount — the only place text output does so (req 11).

    Thousands separators always, two decimal places always. A missing amount
    renders ``-``: a NULL cell is absent, and printing ``0.00`` would invent a
    number nobody stored. It is a dash rather than a blank because that is what
    absence is already spelled as across this CLI — the review queues,
    ``accounts list`` — and because a blank money cell beside a
    dashed one reads as two different facts. The first bucket of a
    ``net-worth --interval`` series has no prior to difference against, so this
    is the common case, not an edge.

    A ``−`` is never dropped, whatever the kind. "Balances unsigned" exists so
    a checking balance carries no decorative ``+``; read as licence to drop the
    minus it would render a −50,000.00 net worth as +50,000.00.
    """
    amount = _as_decimal(value)
    if amount is None:
        # Text in a money cell is a value, not a missing one. `redact_records`
        # masks a whole-masked money column to a sentinel before the renderer
        # sees it, and spelling that withheld amount `-` would both contradict
        # the JSON/MCP result for the same query and read as a SQL NULL.
        # Matched by shape rather than against the sentinels in use, so a new
        # mask in `privacy/redaction.py` cannot quietly start reading as absent.
        if isinstance(value, str) and value:
            return value
        return "-"
    digits = f"{abs(amount):,.2f}"
    if amount < 0:
        return f"{minus}{digits}"
    # `flow` and `delta` state their direction; a zero has none to state, so it
    # goes unsigned rather than claiming income with a `+`.
    if kind in ("flow", "delta") and amount > 0:
        return f"+{digits}"
    return digits


def format_percent(value: object, *, minus: str = MINUS) -> str:
    """Stringify one stored ratio as a percent to one place: ``0.0943`` → ``+9.4%``.

    Always signed, like a ``delta``: the sign is the stored ratio's, so a ratio
    over a negative base reads opposite to its numerator. A value that rounds
    to zero states none. Rounds half-even, as ``format_money`` does. A missing
    ratio renders ``-``, as a missing amount does in ``format_money``.
    """
    ratio = _as_decimal(value)
    if ratio is None:
        return value if isinstance(value, str) and value else "-"
    pct = (ratio * 100).quantize(Decimal("0.1"), rounding=ROUND_HALF_EVEN)
    if pct == 0:
        return "0.0%"
    return f"{minus if pct < 0 else '+'}{abs(pct):,}%"


def _format_number(value: object, *, grouped: bool, minus: str) -> str:
    """Stringify a number that is not an amount, at the precision it holds.

    Never rounds. It decides only spelling: the terminal's minus rather than
    ASCII's, so a share count and the amount beside it sign themselves alike,
    and never an exponent, which ``str`` gives a zero ``DECIMAL(28,10)``
    (``0E-10``). Text that is not a number, such as ``-`` for absent, passes
    through.
    """
    if value is None:
        return ""
    if isinstance(value, float):
        value = str(value)
    if isinstance(value, str):
        if not _NUMBER.fullmatch(value):
            return value
        text = format(Decimal(value), "f") if "e" in value.lower() else value
    elif isinstance(value, bool) or not isinstance(value, int | Decimal):
        return str(value)
    elif isinstance(value, Decimal):
        if not value.is_finite():
            return str(value)
        text = format(value, ",f" if grouped else "f")
    else:
        text = format(value, ",d" if grouped else "d")
    return f"{minus}{text[1:]}" if text.startswith("-") else text


@dataclass(frozen=True, slots=True)
class InferredColumns:
    """The declarations :func:`infer_columns` reads off an undeclared result."""

    money: dict[str, Money]
    numeric: tuple[str, ...]
    grouped: tuple[str, ...]
    framing: tuple[str, ...]


def infer_columns(
    columns: Sequence[str],
    records: Sequence[Mapping[str, object]],
    classes: Mapping[str, DataClass],
) -> InferredColumns:
    """Declare the columns of a result no author declared.

    ``sql query`` and a saved report run arbitrary SQL, so nobody said which
    columns are money. The privacy class derived from the query does: an amount
    class marks a column that *can* be money. It also covers share counts and
    per-unit prices, which must keep their stored places, so a column is money
    only when its values hold cents: ``DECIMAL`` at two places or fewer, or a
    computed float that does not round away to ``0.00``.

    The kind is always ``balance``, the neutral one. ``SUM(ABS(amount))`` is
    positive spending, and a ``+`` or a colour would call it income.

    Dates and ids are never grouped: a year is not a count of 2,025.
    """
    from moneybin.privacy.taxonomy import MONEY_CLASSES, DataClass

    money: dict[str, Money] = {}
    numeric: list[str] = []
    grouped: list[str] = []
    rounded: list[str] = []
    names_currency = False
    for name in columns:
        values = [v for record in records if (v := record.get(name)) is not None]
        data_class = classes.get(name)
        if data_class is DataClass.CURRENCY and any(
            isinstance(value, str) for value in values
        ):
            names_currency = True
        if not any(
            isinstance(value, int | float | Decimal) and not isinstance(value, bool)
            for value in values
        ):
            continue
        if data_class in MONEY_CLASSES and all(_holds_cents(v) for v in values):
            money[name] = Money("balance")
            if any(
                isinstance(v, float) and abs(v - round(v, 2)) > 1e-6 for v in values
            ):
                rounded.append(name)
            continue
        numeric.append(name)
        if data_class not in (DataClass.TXN_DATE, DataClass.RECORD_ID):
            grouped.append(name)
    return InferredColumns(
        money=money,
        numeric=tuple(numeric),
        grouped=tuple(grouped),
        # Both said rather than guessed. The SQL may have summed several
        # currencies, and an averaged unit price is indistinguishable from an
        # averaged amount: DuckDB returns both as a DOUBLE of the same class.
        framing=(
            *(
                ("currency not selected; add currency_code to name it",)
                if money and not names_currency
                else ()
            ),
            *(
                (
                    f"{', '.join(rounded)} rounded to 2 places; "
                    "--output json has every digit",
                )
                if rounded
                else ()
            ),
        ),
    )


def _holds_cents(value: object) -> bool:
    """Whether two decimal places can state this value without misreading it."""
    if isinstance(value, Decimal):
        exponent = value.as_tuple().exponent
        return isinstance(exponent, int) and exponent >= -2
    if isinstance(value, float):
        return not 0 < abs(value) < 0.005
    return False


def color_enabled(stream: object, env: Mapping[str, str]) -> bool:
    """Return whether ``stream`` should carry colour (requirement 15).

    Takes the stream and the environment rather than reading globals so the
    gate is testable with real values instead of a patched module.
    """
    if "NO_COLOR" in env:
        return False
    isatty = getattr(stream, "isatty", None)
    return bool(isatty and isatty())


def render_human_text(result: RenderableType, *, terminal: TerminalPolicy) -> str:
    """Render one answer once at the selected width for output or paging."""
    from rich.console import Console
    from rich.segment import Segment, Segments

    console = Console(
        markup=False,
        highlight=False,
        no_color=not terminal.style,
        width=terminal.width,
        force_terminal=terminal.style,
        color_system="standard" if terminal.style else None,
    )
    renderable = result.table if isinstance(result, _RowsAnswer) else result
    # `render` + `split_lines`, not `render_lines`: the latter crops every
    # line to the console width, which would silently truncate a `build_code`
    # token wider than the terminal. Nothing else can exceed the width — a
    # table is sized to it and prose wraps inside it — so the only wider line
    # is one that asked to stay whole, and the pager decides how to show it.
    lines = Segment.split_lines(console.render(renderable, console.options))
    safe_segments = (
        Segment(
            _TERMINAL_CONTROL.sub("", _TERMINAL_ESCAPE.sub("", segment.text)),
            segment.style,
            segment.control,
        )
        for line in lines
        for segment in (*line, Segment.line())
    )
    with console.capture() as capture:
        # crop=False for the same reason as `render` above: `print` crops to
        # the console width by default, and would take the tail of the one
        # line the block deliberately left wider than the terminal.
        console.print(Segments(safe_segments), end="", crop=False)
    # A `Table.grid()` cell (`build_summary`'s label/value layout) pads a
    # shorter value with spaces to the column's own widest row, so the
    # padding lives inside the table's segments before this function ever
    # sees them — `render` above never pads to the *console* width and cannot
    # remove it either. Stripped per physical line
    # rather than from the joined text so an intentional blank line survives.
    text = "\n".join(line.rstrip(" ") for line in capture.get().split("\n"))
    return (
        text if not isinstance(result, _RowsAnswer) else text + result.disclosure + "\n"
    )


#: Stands in for the columns a width fit dropped, in the position it dropped
#: them. DuckDB's box renderer and pandas both mark the gap this way rather
#: than silently splicing the ends together, which would read as a projection
#: that never had a middle.
ELISION = "…"

# The one word text output uses for a category it cannot name (requirement 30).
# It lives beside the renderer that lowercases it for the framing clause rather
# than in a domain module, because nothing below the CLI has an opinion about
# it: `core.fct_transactions.category` is NULL for these rows and the JSON
# branch passes that NULL through untouched. Text is the only surface that owes
# the reader a word here, and one word is the point — a column carrying both
# `Uncategorized` and a raw provider code is the defect, not a disclosure of it.
UNCATEGORIZED_LABEL = "Uncategorized"


@dataclass(frozen=True, slots=True)
class Placeholder:
    """What an absent value renders as in one declared column.

    The caller passes the stored value through — ``None`` and all — and the
    renderer substitutes. Declaring it rather than substituting at the call
    site is what makes the count beneath the table exact: absence is read off
    the stored value, so neither a description nor a category a person
    *authored* as ``Uncategorized`` can be mistaken for a missing one. That is
    the same distinction ``--output json`` keeps by carrying the NULL through.

    The column is the other half of the declaration. A taxonomy gap lives in
    one column, and every other cell in the row is data.
    """

    column: str
    value: str
    show_count: bool = True


@dataclass(frozen=True, slots=True)
class _RowsAnswer:
    """A table and its one-line disclosure, rendered as one answer."""

    table: RenderableType
    disclosure: str

    def __rich_console__(self, console: object, options: object):
        from rich.segment import Segment

        yield self.table
        yield Segment(self.disclosure + "\n")


def _cell_width(cell: RenderableType) -> int:
    from rich.cells import cell_len  # defer heavy import
    from rich.text import Text  # defer heavy import

    return cell_len(cell.plain if isinstance(cell, Text) else str(cell))


def _table_width(widths: Sequence[int]) -> int:
    """Rendered width of a default-box table whose columns hold ``widths``.

    Measured against Rich rather than derived from its source: one padding
    column either side of each cell plus one border between and around them
    comes to ``3n + 1``, exact for every column count and content width tried.
    """
    return sum(widths) + 3 * len(widths) + 1


def _fit_columns(widths: Sequence[int], available: int) -> tuple[int, ...]:
    """Indices of the columns that fit ``available``, keeping first and last.

    The ends are what identify a row and carry the answer — a spending table
    reads as `month … total`, and dropping either end for two middle dimensions
    loses the question and keeps the qualifiers. The rest of the budget buys
    the most columns it can, split as evenly as it can between the two ends, so
    what survives a hard squeeze is the widest possible frame rather than a
    prefix. This is DuckDB's and pandas' behaviour, measured.

    Returns every index when the whole projection fits, so a caller can tell an
    elided table from a complete one by length alone.
    """
    total = len(widths)
    if total == 0 or _table_width(widths) <= available:
        return tuple(range(total))
    if total == 1:
        return (0,)
    # Everything dropped is one contiguous run, so a candidate projection is
    # exactly a head length and a tail length. Running sums price one in
    # constant time, and the widest affordable tail only shrinks as the head
    # grows — so one pass over the heads reaches every candidate that could
    # win. Rebuilding and re-summing each pair instead is cubic, which is five
    # seconds at 800 columns, and nothing caps a report's output width.
    prefix = list(accumulate(widths, initial=0))
    suffix = list(accumulate(reversed(widths), initial=0))

    def fits(head: int, tail: int) -> bool:
        # One column of ELISION stands between the two halves, so its width is
        # reserved before anything competes for the remainder.
        cells = prefix[head] + suffix[tail] + len(ELISION)
        return cells + 3 * (head + tail + 1) + 1 <= available

    # The ends are kept whether or not they fit: a table squeezed past its own
    # frame still has to render something, and they are what identify the row.
    best = (1, 1)
    tail = total - 2
    for head in range(1, total - 1):
        tail = min(tail, total - head - 1)  # a dropped run needs somewhere to be
        while tail >= 1 and not fits(head, tail):
            tail -= 1
        if tail < 1:
            # A longer head costs strictly more, so no later head fits either.
            break
        # Most columns wins. Between two that show the same number, the more
        # balanced split, then the head — so a squeeze keeps the widest frame
        # rather than a prefix, and an odd count leans left.
        if (head + tail, -abs(head - tail), head) > (
            best[0] + best[1],
            -abs(best[0] - best[1]),
            best[0],
        ):
            best = (head, tail)
    head, tail = best
    return (*range(head), *range(total - tail, total))


def _word_width(cell: RenderableType) -> int:
    """Width of the longest word in ``cell``, the narrowest it folds cleanly."""
    from rich.cells import cell_len  # defer heavy import
    from rich.text import Text  # defer heavy import

    text = cell.plain if isinstance(cell, Text) else str(cell)
    return max(map(cell_len, text.split()), default=0)


def _share_width(
    natural: Sequence[int], words: Sequence[int], budget: int
) -> list[int] | None:
    """Split ``budget`` between text columns without breaking words.

    Rich narrows the widest column first and ignores word length, which prints
    ``Transportati`` above ``on``. Here the widest column still gives way first,
    but no column goes below its longest word until every one is at it; past
    that, the longest words are the ones that break.
    """
    roomy = sum(words) <= budget
    lower = list(words) if roomy else [1] * len(words)
    upper = list(natural) if roomy else list(words)
    if sum(lower) > budget:
        return None
    widths = lower
    for level in range(1, max(upper, default=0) + 1):
        tried = [
            min(max(level, low), high) for low, high in zip(lower, upper, strict=True)
        ]
        if sum(tried) > budget:
            break
        widths = tried
    spare = budget - sum(widths)
    for at, high in enumerate(upper):
        if spare > 0 and widths[at] < high:
            widths[at] += 1
            spare -= 1
    return widths


def _drop_optional(
    columns: Sequence[str],
    widths: Sequence[int],
    optional: Sequence[str],
    available: int,
) -> tuple[int, ...]:
    """Indices left after dropping ``optional`` columns, last first, until it fits.

    Every other column is essential and stays even when the table still does
    not fit, because the essential set is the command's answer and Rich can
    still wrap its text. Unlike ``_fit_columns`` this chooses by declared
    importance rather than by position, so a measure in the middle survives.
    """
    kept = list(range(len(columns)))
    for name in reversed(optional):
        if _table_width([widths[i] for i in kept]) <= available:
            break
        kept.remove(columns.index(name))
    return tuple(kept)


@dataclass(frozen=True)
class ColumnView:
    """What a command renders now, and how many columns it could have."""

    names: list[str]
    rows: Iterable[tuple[object, ...]]
    total: int


def column_view[T](
    columns: Sequence[tuple[str, Callable[[T], object]]],
    records: Iterable[T],
    *,
    default: Sequence[str],
    wide: bool,
) -> ColumnView:
    """Project ``records`` onto the columns a narrow terminal should show.

    The header list and every row come from one declaration, so they cannot
    drift apart — a column moved in ``columns`` moves in both. Naming the
    columns beside a separately-built positional row tuple is the same list
    written twice, and the copy that goes wrong is the one no reader checks.

    ``default`` is the curated answer to "what does this command report": the
    columns that survive an 80-column terminal, chosen by the author rather
    than by measuring widths, exactly as a report's ``default_columns`` is.
    Width-based fitting is the fallback for a caller that has no such answer;
    it cannot know that ``market value`` matters more than ``avg cost``.

    Rows stay lazy so the non-fitting render path keeps streaming.
    """
    extract = dict(columns)
    chosen = [name for name, _ in columns] if wide else list(default)
    unknown = [name for name in chosen if name not in extract]
    if unknown:
        # Refused rather than skipped: a silently dropped column renders a view
        # nobody declared and leaves the typo in place indefinitely.
        raise ValueError(f"undeclared column(s) {unknown} for this table")
    return ColumnView(
        names=chosen,
        rows=(tuple(extract[name](record) for name in chosen) for record in records),
        total=len(columns),
    )


def build_rows(
    columns: Sequence[str],
    rows: Iterable[Sequence[object]],
    *,
    money: Mapping[str, Money] | None = None,
    numeric: Sequence[str] | None = None,
    grouped: Sequence[str] | None = None,
    percent: Sequence[str] | None = None,
    nowrap: Sequence[str] | None = None,
    total_columns: int | None = None,
    total_rows: int | None = None,
    has_more: bool = False,
    placeholder: Placeholder | None = None,
    framing: Sequence[str] = (),
    fit: bool = False,
    optional: Sequence[str] | None = None,
    terminal: TerminalPolicy | None = None,
    reporting_timezone: str | None = None,
) -> RenderableType:
    """Build ``rows`` as a table renderable (requirement 2).

    ``money`` declares the columns holding amounts, keyed by header name.
    Declared columns are formatted by :func:`format_money`, right-aligned
    (requirement 13), and coloured from their kind (requirement 14). Every
    other column prints its value as-is.

    ``numeric`` names the columns that hold a bare number that is not an
    amount — a share count, a per-unit price, an FX rate, a match score. They
    are right-aligned (requirement 9 covers every numeric column, not only
    amounts) and never fold, matching ``money``'s no-fold guarantee. Every
    stored digit prints — no rounding, no exponent, no grouping, and the same
    minus glyph a money column uses — because many `numeric=` columns
    already carry a deliberately un-grouped precision (`fx list`'s rate,
    `investments holdings`' avg cost) that thousands-grouping would not change
    the digits of but would visually clutter for no reason.

    ``grouped`` is the strict subset of ``numeric`` whose `int`/`Decimal`
    values should additionally get thousands grouping — `format_money`-style,
    but without rounding or a sign glyph, since the column is not an amount.
    Opt-in, not inferred from the type, because a `Decimal` FX rate and a
    `Decimal` row count share a Python type but not a formatting convention;
    a caller with no per-row semantics to protect (`sql query`'s dynamic
    result columns, `db info`'s table row counts) passes the same sequence to
    both. A value that arrives as `str` (a per-unit price stored at more
    precision than `int`/`Decimal` would preserve, e.g. `"8.2987654321"`)
    is never grouped regardless of this declaration.

    ``percent`` is the subset of ``numeric`` holding a stored ratio, rendered
    by :func:`format_percent` as ``+9.4%`` rather than as stored.

    ``nowrap`` names a column that holds ordinary text this table must not fold
    — a timestamp, a status word — where requirement 13's right-alignment does
    not apply because the column is not a number. It shares ``numeric``'s
    no-fold guarantee only; it stays left-aligned and is never grouped.

    Measured, not assumed. While a table fits its terminal nothing is squeezed
    and this declaration changes no output at all. It decides only what gives
    way when a table does not fit — and a curated default reaches that point
    too, since a header-width contract bounds the header and a
    ``DECIMAL(28,10)`` quantity or a ``carried_forward`` status is wider than
    its name. There the declaration moves the fold off the number and onto the
    text beside it, which is the trade this module already states as "nothing
    lies": a folded id is ugly and a folded ``8.2987654321`` is a different,
    plausible price. Past that, on a projection far too wide — nine columns at
    80 — Rich pays for every unwrappable column out of the wrappable ones and
    can leave a text column at zero width. An empty column announces itself
    and a reader widens the terminal; a wrong number does not. Curation, not
    this flag, is the answer for a table that does not fit.

    ``total_columns`` is the width of the full projection when ``columns`` is a
    narrowed view of it, and produces the result-framing line beneath the table
    (requirement 10). A caller with no column policy leaves it ``None`` and
    frames nothing.

    ``framing`` adds the caller's own clauses to that line — a fact every row
    shares and the table therefore omits, such as the one currency they are in.

    ``total_rows`` is the size of the whole result when ``rows`` is one page of
    it, and frames the remainder (requirement 34). ``has_more`` says whether a
    further page exists, and gates the continuation the frame offers: the
    count and the remedy answer different questions. A filtered total holds
    steady across a cursor walk, so on the last page of one it still exceeds
    the page length — the table is honestly a slice of 2,046, and `--limit`
    would still fetch nothing. It defaults to ``False`` so a caller that has
    not thought about paging discloses the slice without promising more.

    ``placeholder`` declares what an absent value renders as, and in which
    column. When ``show_count`` is set, the framing line counts substitutions
    even when every column is visible (requirement 30).

    ``optional`` names the columns a ``--wide`` view may omit when the whole
    projection is wider than the terminal, listed most important first; the
    last is dropped first, and every column not named stays. A `--wide` table
    has no wider view to point at, so the frame names what it omitted and
    points at a wider terminal or JSON instead (requirement 10). Exclusive with
    ``fit``, which chooses by position rather than by importance.

    Every clause shares one line. Four lines beneath a two-row table would cost
    more screen than the result they describe.

    **One line per record, always** (requirement 35). This renderer never
    deduplicates, merges, or suppresses a row. `reports net-worth-accounts` is
    one row per (account, date), so one real account that cross-source dedup
    left as two unlinked accounts shows as two rows on the same date;
    collapsing them here would make the output look right while the total
    stayed wrong, removing the symptom that finds the defect.
    """
    from rich import box  # defer heavy import
    from rich.console import (
        Console,  # defer heavy import
    )
    from rich.table import Table  # defer heavy import
    from rich.text import Text  # defer heavy import

    if terminal is None:
        from moneybin.cli.utils import get_terminal_policy

        terminal = get_terminal_policy()

    declared = money or {}
    declared_numeric = set(numeric or ())
    # Formatting and atomicity are separate declarations. A per-unit price is
    # deliberately absent from `money` so `format_money` cannot round it to
    # `0.00`, and that exclusion silently took the no-fold guarantee with it.
    # `nowrap` shares only the no-fold guarantee — it is ordinary text, not a
    # number, so it never joins `declared_numeric` and never right-aligns.
    unwrappable = set(declared) | declared_numeric | set(nowrap or ())
    # markup=False because every cell is data, much of it user-authored — a
    # merchant name, a report description. Rich reads `[...]` as a style tag, so
    # a default console drops "spend [excluding rent]" to "spend " and lets
    # stored text steer the terminal. highlight=False for the same reason one
    # level up: Rich's auto-highlighter colours bare numbers on sight, which
    # would decide a money column's colour from its value and defeat req 14.
    console = Console(
        markup=False,
        highlight=False,
        no_color=not terminal.style,
        width=terminal.width,
        force_terminal=terminal.style,
        color_system="standard" if terminal.style else None,
    )
    absent_at: int | None = None
    absent_as = ""
    if placeholder is not None:
        if placeholder.column not in columns:
            # Refused rather than skipped, for the reason `column_view` gives:
            # a disclosure that silently counts nothing reads exactly like a
            # table with no gaps, and leaves the typo in place indefinitely.
            raise ValueError(f"undeclared placeholder column {placeholder.column!r}")
        if placeholder.column in declared:
            # Same silent-zero failure, one column over: `_cells` formats a
            # money cell through `format_money`, which spells a missing amount
            # `-` itself, so a placeholder here would never substitute and the
            # count would sit at zero forever.
            raise ValueError(f"placeholder on money column {placeholder.column!r}")
        absent_at = columns.index(placeholder.column)
        absent_as = placeholder.value

    date_columns: set[int] = set()

    def rendered_rows() -> Iterable[tuple[list[RenderableType], bool]]:
        zone = reporting_timezone
        for row in rows:
            date_columns.update(
                i
                for i, value in enumerate(row)
                if isinstance(value, date) and not isinstance(value, datetime)
            )
            if zone is None and any(isinstance(value, datetime) for value in row):
                from moneybin.database import get_database
                from moneybin.repositories.profile_settings_repo import (
                    ProfileSettingsRepo,
                )

                with get_database(read_only=True) as db:
                    zone = ProfileSettingsRepo(db).get_reporting_timezone()
            yield _cells(
                columns,
                row,
                declared,
                absent_at,
                absent_as,
                numeric=frozenset(declared_numeric),
                grouped=frozenset(grouped or ()) & declared_numeric,
                percent=frozenset(percent or ()) & declared_numeric,
                minus=terminal.minus,
                reporting_timezone=zone,
            )

    cells_source = rendered_rows()
    if fit and optional:
        raise ValueError("fit and optional are exclusive")
    unknown_optional = [name for name in optional or () if name not in columns]
    if unknown_optional:
        # Refused for the reason `column_view` gives an unknown column.
        raise ValueError(f"undeclared optional column(s) {unknown_optional}")
    kept = tuple(range(len(columns)))
    if (fit or optional) and columns:
        # The one path that buffers the whole result, and it has no choice: a
        # column is as wide as its widest value, so every record has to be
        # rendered before the first column can be sized. Every other path
        # streams. `reports run` defaults to `CLI_MAX_ROWS` (1,000,000) records
        # and Rich already keeps its own copy of each cell, so a second copy of
        # the result is what turns a large-but-renderable report into an
        # out-of-memory failure.
        cells_source = list(cells_source)
        widths = [
            max(
                _cell_width(name),
                max((_cell_width(cells[i]) for cells, _ in cells_source), default=0),
            )
            for i, name in enumerate(columns)
        ]
        kept = (
            _drop_optional(columns, widths, optional, console.width)
            if optional
            else _fit_columns(widths, console.width)
        )
    omitted = [name for i, name in enumerate(columns) if i not in kept]
    # The single gap in a prefix-plus-suffix selection, or None when nothing
    # was dropped. An optional drop can leave several gaps, so it marks none
    # and names the omitted columns in the frame instead.
    gap = (
        None
        if optional
        else next(
            (at for at, i in enumerate(kept[:-1]) if kept[at + 1] != i + 1),
            None,
        )
    )

    table = Table(box=box.ASCII if terminal.ascii else box.HEAVY_HEAD)
    for at, i in enumerate(kept):
        name = columns[i]
        is_money = name in declared
        is_number = name in unwrappable
        # Requirement 9 right-aligns every numeric column, not only amounts;
        # `nowrap` is text (a timestamp, a status word) and stays left.
        is_right_aligned = is_money or name in declared_numeric
        table.add_column(
            Text(name),
            justify="right" if is_right_aligned else "left",
            # Text folds; a number does not. Folding only saves a value that
            # has a space to break on, and the text values most likely to
            # overflow here have none — an account id, a checksum, a display
            # name ending in a masked last four. Rich's default elides those,
            # dropping exactly the characters that tell two rows apart, so a
            # ragged row is the cheaper failure than a wrong one.
            #
            # A number inverts that trade. Folded after the decimal point,
            # `1,200.00` renders `1,200.` above `00`, and the first line is a
            # complete, plausible number two orders of magnitude off; `cli.md`
            # calls that a correctness bug rather than a cosmetic one. Marking
            # numbers unwrappable spends the squeeze on the text columns first,
            # which is what makes nine ordinary columns fit 80 at all. When
            # even that is not enough the ellipsis leaves the cell visibly
            # partial, because a silently cropped `1,234,56` is the failure
            # this whole branch exists to prevent.
            #
            # The test is `unwrappable`, not `declared`: the misread does not
            # need an amount. `avg cost` is DECIMAL(28,10) and is kept out of
            # `money` precisely so it is not rounded to two places, and folding
            # `8.2987654321` into `8.298` above `7654321` is the same wrong
            # number by the same mechanism. A share count folds identically.
            overflow="ellipsis" if is_number else "fold",
            no_wrap=is_number,
        )
        if at == gap:
            table.add_column(Text(ELISION), justify="center", overflow="fold")
    # Counted off the kept columns, not the caller's whole projection: the
    # disclosure is about what this table shows, and a placeholder in a column
    # the fit dropped is not on screen to be misread.
    count_absent = (
        placeholder is not None and placeholder.show_count and absent_at in kept
    )
    rendered = 0
    flagged = 0
    # Widths of the kept columns, for sharing a narrow terminal between them.
    full = [_cell_width(columns[i]) for i in kept]
    words = [_word_width(columns[i]) for i in kept]
    for cells, absent in cells_source:
        row_cells = [cells[i] for i in kept]
        if gap is not None:
            row_cells.insert(gap + 1, ELISION)
        for at, i in enumerate(kept):
            full[at] = max(full[at], _cell_width(cells[i]))
            words[at] = max(words[at], _word_width(cells[i]))
        table.add_row(*row_cells)
        rendered += 1
        if absent and count_absent:
            flagged += 1
    # A date is one token: folded, `2025-06-10` reads `2025-0` above `6-10`.
    # Set once the rows have been seen, because only the values say which
    # columns hold dates and this path otherwise streams.
    for at, i in enumerate(kept):
        if i in date_columns:
            column = table.columns[at + (gap is not None and at > gap)]
            column.no_wrap = True
            column.overflow = "ellipsis"
    frame = [*full, *([len(ELISION)] if gap is not None else [])]
    if _table_width(frame) > console.width:
        text = [
            at
            for at, i in enumerate(kept)
            if i not in date_columns and columns[i] not in unwrappable
        ]
        budget = console.width - (_table_width(frame) - sum(full[at] for at in text))
        shared = _share_width([full[a] for a in text], [words[a] for a in text], budget)
        for at, width in zip(text, shared or (), strict=False):
            table.columns[at + (gap is not None and at > gap)].width = width
    # Rich holds every cell now, so let a buffered measurement copy go before
    # rendering allocates its own.
    del cells_source
    # Counted from what was actually printed, so a caller's declared narrowing
    # and the renderer's own width fit are disclosed by one line rather than
    # two — and a fit the caller never asked about still cannot happen silently.
    whole = total_columns if total_columns is not None else len(columns)
    clauses: list[str] = []
    if total_rows is not None and total_rows > rendered:
        # Grouped, because the count exists to answer "how much is there?" and
        # 2046 answers it less well than 2,046 at a glance.
        clauses.append(f"{rendered:,} of {total_rows:,} shown")
    if has_more:
        # `--limit`, never `--cursor`: the cursor takes an opaque token text
        # output does not supply, so naming it sends the reader into a usage
        # error. Offered only against a page that exists, because a remedy
        # that fetches nothing is worse than no remedy at all.
        clauses.append("raise --limit for more")
    if optional and omitted:
        clauses.append(
            f"{len(kept)} of {whole} columns fit — {', '.join(omitted)} "
            "omitted; widen the terminal or use --output json"
        )
    elif whole > len(kept):
        clauses.append(f"{len(kept)} of {whole} columns shown — --wide for all")
    if placeholder is not None and flagged:
        clauses.append(f"{flagged} {placeholder.value.lower()}")
    clauses.extend(framing)
    if clauses:
        # stdout, and reachable under `-q` (this renderer takes no such
        # parameter): both are load-bearing. `moneybin reports spending-trend >
        # report.txt` has to capture the disclosure with the table it describes,
        # or the file records a truncated result that reads as a whole one.
        return _RowsAnswer(table, " · ".join(clauses))
    return table


def render_rows(
    columns: Sequence[str],
    rows: Iterable[Sequence[object]],
    *,
    money: Mapping[str, Money] | None = None,
    numeric: Sequence[str] | None = None,
    grouped: Sequence[str] | None = None,
    percent: Sequence[str] | None = None,
    nowrap: Sequence[str] | None = None,
    total_columns: int | None = None,
    total_rows: int | None = None,
    has_more: bool = False,
    placeholder: Placeholder | None = None,
    framing: Sequence[str] = (),
    fit: bool = False,
    optional: Sequence[str] | None = None,
    terminal: TerminalPolicy | None = None,
) -> None:
    """Render ``rows`` as a table to stdout using :func:`build_rows`."""
    from rich.console import Console

    if terminal is None:
        from moneybin.cli.utils import get_terminal_policy

        terminal = get_terminal_policy()
    console = Console(
        markup=False,
        highlight=False,
        no_color=not terminal.style,
        width=terminal.width,
        force_terminal=terminal.style,
        color_system="standard" if terminal.style else None,
    )
    result = build_rows(
        columns,
        rows,
        money=money,
        numeric=numeric,
        grouped=grouped,
        percent=percent,
        nowrap=nowrap,
        total_columns=total_columns,
        total_rows=total_rows,
        has_more=has_more,
        placeholder=placeholder,
        framing=framing,
        fit=fit,
        optional=optional,
        terminal=terminal,
    )
    if isinstance(result, _RowsAnswer):
        console.print(result.table)
        typer.echo(result.disclosure)
        return
    console.print(result)


def build_summary(
    pairs: Sequence[tuple[str, str | int]],
    *,
    title: str | None = None,
    terminal: TerminalPolicy | None = None,
    min_label_width: int = 0,
) -> RenderableType:
    """Build labelled scalars for composition with rows in one answer (requirement 10).

    ``min_label_width`` holds the value column still across receipts whose
    longest label differs by outcome.

    An ``int`` value is a count and is grouped by thousands here, so no receipt
    formats its own; an integer that is not a count (a seed, a year) arrives as
    ``str``.

    A long single-token value (an id, a path) that does not fit beside its
    label moves to a line of its own, whole. One wider than the terminal
    itself is written unbroken and left for the terminal to wrap: a newline
    inserted mid-path is a character the path does not have, so it breaks when
    copied and never matches a search. It is never cut with ``…`` either, which
    would discard the filename. Numbers get the ellipsis treatment in
    `build_rows` because a partial number misreads as a whole one.

    Each pair is its own `Text` (a `Group`, not one combined multi-line
    `Text`) so one line's wrap never depends on another's.
    """
    from rich.cells import cell_len
    from rich.console import Group
    from rich.text import Text

    if not pairs:
        return Text()
    if terminal is None:
        from moneybin.cli.utils import get_terminal_policy

        terminal = get_terminal_policy()
    width = max(min_label_width, *(len(label) for label, _ in pairs)) + 1
    lines: list[RenderableType] = []
    if title is not None:
        title_line = Text()
        title_line.append(title, style=str(Style.HIERARCHY))
        lines.append(title_line)
    for label, value in pairs:
        # A bool is an int to Python and to pyright, and would print as `1`.
        count = isinstance(value, int) and not isinstance(value, bool)
        text = f"{value:,}" if count else str(value)
        line = Text()
        line.append(f"{label}:", style=str(Style.CONTEXT))
        if any(cell_len(token) > terminal.width for token in text.split()):
            lines.append(line)
            lines.extend(
                Text(part, overflow="ignore")
                for part in textwrap.wrap(
                    text,
                    terminal.width,
                    break_long_words=False,
                    break_on_hyphens=False,
                )
            )
            continue
        line.append(" " * (width - len(label) - 1))
        line.append(f" {text}")
        lines.append(line)
    return Group(*lines)


def build_code(text: str) -> RenderableType:
    """A code block — SQL, a template — carried inside one answer.

    `overflow="ignore"`, which in Rich also means no wrapping: every line
    reaches the terminal exactly as written. The default `fold` would break
    an identifier wider than the terminal across two physical lines, and a
    statement copied back from that no longer parses — a token is the one
    thing a code block must never split. `render_human_text` does not crop,
    so a line wider than the terminal is the pager's to show, not lost. Not
    `build_summary`, whose label grid pads and reflows a value as prose.
    """
    from rich.text import Text

    return Text(text, overflow="ignore")


def build_next_step(
    reason: str,
    command: str,
    *,
    terminal: TerminalPolicy | None = None,
    indent: str = "",
) -> RenderableType:
    """Wrap a hint's reason while preserving its command as one copyable line."""
    from rich.console import Group
    from rich.text import Text

    from moneybin.cli.utils import get_terminal_policy, terminal_safe_text

    if terminal is None:
        terminal = get_terminal_policy()
    reason = terminal_safe_text(reason).rstrip(" .:")
    command = terminal_safe_text(command)
    prefix = f"{indent}{terminal.symbols.action} {reason}:"
    inline = Text(f"{prefix} {command}", overflow="ignore")
    if inline.cell_len <= terminal.width:
        return inline
    return Group(Text(prefix), Text(f"{indent}{command}", overflow="ignore"))


def compose_human_result(
    parts: Sequence[object], *, disclosures: Sequence[str] = ()
) -> RenderableType:
    """Compose scalars, rows, and disclosures before terminal paging."""
    from rich.console import Group
    from rich.text import Text

    rendered = list(parts)
    if disclosures:
        rendered.append(Text("\n".join(disclosures)))
    return Group(*cast("Sequence[RenderableType]", rendered))


def render_summary(
    pairs: Sequence[tuple[str, str | int]],
    *,
    title: str | None = None,
    terminal: TerminalPolicy | None = None,
) -> None:
    """Render labelled scalars to stdout as aligned pairs (requirement 3).

    Amounts arrive already through :func:`format_money`, so this renderer never
    stringifies one itself; an ``int`` is a count, grouped by thousands.

    ``title`` heads the block when a command prints more than one of them and
    the reader needs to know which is which; `stats` emits one per metric
    domain.
    """
    from rich.console import Console

    if terminal is None:
        from moneybin.cli.utils import get_terminal_policy

        terminal = get_terminal_policy()

    Console(
        markup=False,
        highlight=False,
        no_color=not terminal.style,
        width=terminal.width,
        force_terminal=terminal.style,
        color_system="standard" if terminal.style else None,
    ).print(build_summary(pairs, title=title, terminal=terminal), crop=False)


def render_note(message: str, *, quiet: bool = False, warn: bool = False) -> None:
    """Render one informational line to stderr (requirement 4).

    stderr because a note is a diagnostic *about* the answer, not the answer:
    redirecting a command to a file must capture the result without prose mixed
    into it. Silenced by ``-q``, which never reaches a row or a summary.
    """
    if quiet:
        return
    if warn and color_enabled(sys.stderr, os.environ):
        from rich.console import Console  # defer heavy import

        # soft_wrap=True disables Rich's own word-wrap and crop for this print:
        # without it, Console.print folds a long note mid-token at the terminal
        # width and leaves a trailing space on the broken line — a note is one
        # line of prose, not a table cell, so there is nothing to gain from
        # Rich reflowing it and a real cost (rule 10) if it does.
        Console(stderr=True, markup=False, highlight=False).print(
            message, style=Style.WARNING, soft_wrap=True
        )
        return
    typer.echo(message, err=True)


def format_instant(value: datetime, *, reporting_timezone: str | None = None) -> str:
    """Render a typed instant in the persisted calendar, including offset and zone."""
    from zoneinfo import ZoneInfo

    from moneybin.temporal import as_utc

    if reporting_timezone is None:
        raise ValueError(
            "Human instant rendering requires the persisted reporting timezone"
        )
    local = as_utc(value).astimezone(ZoneInfo(reporting_timezone))
    return f"{local.isoformat(sep=' ')} [{reporting_timezone}]"


def _cells(
    columns: Sequence[str],
    row: Sequence[object],
    declared: Mapping[str, Money],
    absent_at: int | None = None,
    absent_as: str = "",
    *,
    numeric: Sequence[str] | frozenset[str] = (),
    grouped: Sequence[str] | frozenset[str] = (),
    percent: Sequence[str] | frozenset[str] = (),
    minus: str = MINUS,
    reporting_timezone: str | None = None,
) -> tuple[list[RenderableType], bool]:
    """Render one record's cells, and report whether the declared value was absent.

    A money cell becomes a ``Text`` carrying its own style, which is how a
    per-value colour survives ``markup=False`` — the alternative is embedding
    style tags in the string, which is the markup this renderer disables.

    ``absent_at`` names the column a caller declared a placeholder for. A
    ``None`` there renders as ``absent_as`` and is reported in the second
    element. The substitution and the report come from the same test, on the
    stored value, so the count cannot be confused by a *stored* string that
    happens to equal the placeholder — which is the distinction ``--output
    json`` preserves by carrying the NULL through untouched.

    ``grouped`` names the columns from ``build_rows``' own ``grouped=``
    declaration. An ``int`` (never ``bool``) or ``Decimal`` value there is
    grouped by thousands with Python's ``,`` format spec, which changes
    nothing about the value's scale or sign — only how the digits before the
    point are punctuated. A ``str`` value (a per-unit price already stringified
    at a precision `int`/`Decimal` construction would not preserve) is left
    exactly as stored, and so is any column not named here at all.
    """
    from rich.text import Text  # defer heavy import

    cells: list[RenderableType] = []
    # strict: a row and its header are built together at every call site, so a
    # length mismatch is a programming error. Zipping leniently would drop the
    # trailing cell silently, which is the failure requirement 35 exists to
    # prevent — a wrong table that looks right.
    absent = False
    for at, (name, value) in enumerate(zip(columns, row, strict=True)):
        column_money = declared.get(name)
        if column_money is None:
            if value is None and at == absent_at:
                # NULL only, deliberately. A whitespace-only category is
                # reachable and is *not* treated as absent here, because
                # the queue filter selects `category IS NULL`
                # and would not surface it: labelling it would advertise a row
                # `transactions categorize run` cannot act on. Making the two
                # agree means normalizing blanks in staging, which is a change
                # to what the queue contains rather than to how it renders.
                absent = True
                cells.append(Text(absent_as))
            elif isinstance(value, datetime):
                cells.append(
                    Text(format_instant(value, reporting_timezone=reporting_timezone))
                )
            elif name in percent and not isinstance(value, bool):
                cells.append(Text(format_percent(value, minus=minus)))
            elif name in numeric:
                cells.append(
                    Text(_format_number(value, grouped=name in grouped, minus=minus))
                )
            else:
                cells.append(Text("" if value is None else str(value)))
            continue
        raw_amount = value.amount if isinstance(value, MoneyWithCurrency) else value
        text = format_money(raw_amount, column_money.kind, minus=minus)
        if isinstance(value, MoneyWithCurrency):
            text = f"{text} {value.currency}"
        cells.append(
            Text(
                text,
                style=str(column_money.style_for(raw_amount)),
            )
        )
    return cells, absent


def _as_decimal(value: object) -> Decimal | None:
    """Coerce a money cell to Decimal, or None when there is no amount.

    Goes through ``str`` for a float so a value that arrived as one is read at
    the precision it displays rather than its binary expansion.

    Matches the hardening of the same-named helper in
    ``reports/_framework/convert.py`` rather than reinventing a weaker one:
    ``bool`` is excluded even though it is an ``int`` — a true/false in a money
    column is a declaration bug, and formatting it as ``1.00`` would hide that
    — and an unparseable string renders as absent rather than raising
    ``InvalidOperation`` out of the render layer, where the traceback would
    name neither the column nor the report that declared it.

    A non-finite value is rejected for that same reason, one step earlier than
    it would otherwise surface. ``Decimal("NaN")`` parses without complaint and
    only raises when something *orders* it, which both callers do —
    ``format_money`` at ``amount < 0`` and ``style_for`` at ``amount > 0`` — so
    catching it at construction covers both rather than each separately. An
    infinity does not raise at all; it formats under ``,.2f`` as the word
    ``Infinity``, which a money column would print signed and coloured as
    though it were an amount.
    """
    if value is None or value == "" or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, int | float | str):
        try:
            parsed = Decimal(str(value))
        except InvalidOperation:
            return None
        return parsed if parsed.is_finite() else None
    return None


def render_command_menu(
    sections: Sequence[tuple[str, Sequence[tuple[str, str]]]],
    *,
    terminal: TerminalPolicy,
) -> None:
    """Print a compact discovery menu using the shared terminal styles."""
    from rich.console import Group
    from rich.padding import Padding
    from rich.table import Table
    from rich.text import Text

    parts: list[RenderableType] = [
        Text("MoneyBin - understand your finances", style=str(Style.HIERARCHY))
    ]
    name_width = max(len(name) for _, commands in sections for name, _ in commands)
    for title, commands in sections:
        if not commands:
            continue
        parts.extend([Text(), Text(title, style=str(Style.HIERARCHY))])
        table = Table.grid(padding=(0, 2))
        table.add_column(style=str(Style.ACTION), no_wrap=True, width=name_width)
        table.add_column()
        for name, description in commands:
            table.add_row(name, description)
        parts.append(Padding(table, (0, 0, 0, 2)))
    parts.extend([
        Text(),
        Text("Run moneybin --help for all commands."),
        Text("Run moneybin <command> --help for details."),
    ])
    typer.echo(render_human_text(Group(*parts), terminal=terminal), nl=False)
