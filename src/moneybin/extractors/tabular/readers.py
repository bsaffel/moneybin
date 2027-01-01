"""Stage 2: File readers producing format-agnostic Polars DataFrames.

Each reader converts a specific file type into a Polars DataFrame with
string column names. This is the format-agnostic boundary — everything
downstream operates on DataFrames regardless of source format.
"""

import csv
import datetime
import logging
import re
from dataclasses import dataclass
from io import BytesIO
from pathlib import Path

import polars as pl
import polars.selectors as cs

from moneybin import error_codes
from moneybin.errors import AuthoredValueError, UserError
from moneybin.extractors.tabular.date_detection import (
    detect_date_format,
    parse_amount_str,
)
from moneybin.extractors.tabular.format_detector import (
    FormatInfo,
    TabularRowLimitError,
    _read_sample_lines,  # pyright: ignore[reportPrivateUsage]  # shared package helper
)
from moneybin.extractors.tabular.formats import DATE_TYPED_TABULAR_FIELDS

logger = logging.getLogger(__name__)


DEFAULT_TRAILING_PATTERNS: list[str] = [
    r"^(Total|Grand Total|Sum|Totals)\b",
    r"^(Export(ed)?|Generated|Downloaded|Report) (Date|On|At)\b",
    r"^(Record Count|Row Count|Number of)",
    r"^(Opening|Closing|Beginning|Ending) Balance\b",
    r"^,{3,}$",
    r"^\s*$",
]


@dataclass
class ReadResult:
    """Output of a file reader."""

    df: pl.DataFrame
    skip_rows: int = 0
    rows_skipped_trailing: int = 0
    row_count_warning: bool = False
    sheet_used: str | None = None
    sheet_names: tuple[str, ...] = ()
    """Every sheet in the workbook, in its own order. Empty for other files."""
    has_header: bool = True
    """Whether a header row was consumed. False for a detected-headerless file
    and for schema-typed formats (parquet/feather) where column names are
    metadata, not a consumed row."""
    header_position_ambiguous: bool = False
    """True when auto-detection (``_classify_header_rows``) picked a
    header-like row that has a data-like row somewhere before it. That
    earlier row might be a genuine one- or two-line balance summary (an
    intentionally skipped preamble — see ``_classify_header_rows``'s
    docstring) or real transaction data mistaken for one; detection cannot
    tell those apart. Nothing is lost
    yet at this point — the rows in question are merely classified as
    preamble, not consumed as a header — so this IS dismissible: a caller
    who confirms is ratifying the detected header position, not overriding
    an unrecoverable loss. Always False for an explicit skip_rows (nothing
    to detect) and for the headerless outcome (no header was picked at
    all)."""
    header_position_ambiguous_rows: tuple[tuple[str, ...], ...] = ()
    """The actual disputed row(s) behind ``header_position_ambiguous`` — the
    earlier row(s) ``_classify_header_rows`` found reading as data, as FULL
    positional (unstripped, blanks included) cell tuples — cell ``i`` names
    the same physical column as ``header_position_ambiguous_header_cells[i]``.
    A confirm that names an inference without showing the evidence it's
    ratifying is functionally a silent action (design-principles.md, "Magic
    stays visible") — this is what lets a preview or CLI warning show the
    caller the actual row, not just the fact that one exists. Always empty
    when ``header_position_ambiguous`` is False."""
    header_position_ambiguous_header_cells: tuple[str, ...] = ()
    """The chosen header row's own FULL positional cells, from the SAME
    physical sample as ``header_position_ambiguous_rows`` — lets a caller
    resolve a disputed cell's column identity by POSITION rather than
    guessing against ``df.columns`` (a dropped blank column, or a fastexcel
    ``__UNNAMED__`` rename, would misalign a positional guess there). Always
    empty when ``header_position_ambiguous`` is False."""

    @property
    def other_sheets(self) -> list[str]:
        """The workbook's sheets that were not read."""
        return [name for name in self.sheet_names if name != self.sheet_used]

    @property
    def rows_in_file(self) -> int:
        """Reconciled source-row accounting derived from the reader's fields.

        Sums preamble skipped + header (0/1) + rows loaded + trailing rows
        dropped. Equals the file's physical row count in the common case, but
        is derived from the reader's own accounting — NOT an independent
        physical line count. It can undercount the raw file where the parser
        coalesced rows the reader never saw as separate (repeated-header dedup
        in paginated exports, quoted fields containing embedded newlines). Use
        it to reconcile the reader's accounting, not as a data-loss oracle.
        """
        return (
            self.skip_rows
            + (1 if self.has_header else 0)
            + len(self.df)
            + self.rows_skipped_trailing
        )


def read_file(
    path: Path,
    info: FormatInfo,
    *,
    skip_rows: int | None = None,
    sheet: str | None = None,
    skip_trailing_patterns: list[str] | None = None,
    no_row_limit: bool = False,
    source_bytes: bytes | None = None,
    has_header: bool | None = None,
    declared_date_format: str | None = None,
) -> ReadResult:
    """Read a file into a format-agnostic Polars DataFrame.

    Args:
        path: File path.
        info: Format detection result from Stage 1.
        skip_rows: Explicit skip rows (overrides detection).
        sheet: Excel sheet name (overrides auto-selection).
        skip_trailing_patterns: Regex patterns for trailing junk.
            None = use defaults, [] = no patterns.
        no_row_limit: If True, skip row count limits.
        source_bytes: Already materialized source object to parse.
        has_header: Persisted header decision; None runs detection.
        declared_date_format: Caller-declared date format (an explicit
            ``--date-format``, or a matched/reviewed format's own
            ``date_format``) recognized by header/headerless detection in
            addition to the built-in ``_DATE_FORMATS`` list — see
            ``_looks_like_data_row``'s docstring. ``None`` when detection
            runs with no caller-declared format (unchanged behavior).

    Returns:
        ReadResult with DataFrame and metadata.

    Raises:
        ValueError: If row count exceeds limit without override.
    """
    if info.file_type in ("csv", "tsv", "pipe", "semicolon"):
        result = _read_text(
            path,
            info,
            skip_rows=skip_rows,
            skip_trailing_patterns=skip_trailing_patterns,
            source_bytes=source_bytes,
            has_header=has_header,
            declared_date_format=declared_date_format,
        )
    elif info.file_type == "excel":
        try:
            result = _read_excel(
                path,
                info,
                skip_rows=skip_rows,
                sheet=sheet,
                source_bytes=source_bytes,
                has_header=has_header,
                declared_date_format=declared_date_format,
            )
        except ValueError as exc:
            if sheet is None or "no matching sheet" not in str(exc):
                raise
            raise AuthoredValueError(
                f"No sheet named {sheet!r} in this workbook."
            ) from None
    elif info.file_type == "parquet":
        result = _read_parquet(path, source_bytes=source_bytes)
    elif info.file_type == "feather":
        result = _read_feather(path, source_bytes=source_bytes)
    else:
        raise ValueError(f"No reader for file type: {info.file_type}")

    from moneybin.config import get_settings

    tabular_cfg = get_settings().providers.tabular
    row_count = len(result.df)
    if row_count > tabular_cfg.row_refuse_threshold and not no_row_limit:
        raise TabularRowLimitError(
            f"File has {row_count:,} rows, exceeding the "
            f"{tabular_cfg.row_refuse_threshold:,} row limit. "
            f"Use --no-row-limit to override."
        )
    if row_count > tabular_cfg.row_warn_threshold:
        logger.warning(
            f"⚠️  File has {row_count:,} rows (warning threshold: "
            f"{tabular_cfg.row_warn_threshold:,}). Proceeding with import."
        )
        result.row_count_warning = True

    return result


def _read_text(
    path: Path,
    info: FormatInfo,
    *,
    skip_rows: int | None = None,
    skip_trailing_patterns: list[str] | None = None,
    source_bytes: bytes | None = None,
    has_header: bool | None = None,
    declared_date_format: str | None = None,
) -> ReadResult:
    """Read a text-based tabular file (CSV, TSV, pipe, semicolon).

    Args:
        path: File path.
        info: Format detection result with delimiter and encoding.
        skip_rows: Explicit preamble rows to skip (overrides auto-detection).
        skip_trailing_patterns: Regex patterns for trailing junk rows.
        source_bytes: Already materialized source object to parse.
        has_header: Persisted header decision; None runs detection.
        declared_date_format: Caller-declared date format (an explicit
            ``--date-format``, or a matched/reviewed format's own
            ``date_format``) forwarded to header detection — see
            ``_looks_like_data_row``'s docstring.

    Returns:
        ReadResult with the parsed DataFrame and metadata.
    """
    encoding = info.encoding
    delimiter = info.delimiter or ","

    # Explicit skip_rows implies a header at that row; auto-detection both
    # locates the header and decides whether the file has one at all.
    explicit_skip = skip_rows is not None
    resolved_has_header = True
    preamble_looks_like_data = False
    ambiguous_rows: tuple[tuple[str, ...], ...] = ()
    header_cells: tuple[str, ...] = ()
    if skip_rows is None:
        (
            skip_rows,
            resolved_has_header,
            preamble_looks_like_data,
            ambiguous_rows,
            header_cells,
        ) = _detect_header(
            path,
            encoding,
            delimiter,
            source_bytes=source_bytes,
            declared_date_format=declared_date_format,
        )
    elif has_header is not None:
        resolved_has_header = has_header

    # Only a saved format pins the header, and nothing checked that row yet.
    if (
        explicit_skip
        and resolved_has_header
        and _row_looks_like_data_at(
            path,
            encoding,
            delimiter,
            skip_rows,
            source_bytes=source_bytes,
            declared_date_format=declared_date_format,
        )
    ):
        raise _pinned_header_is_a_transaction()

    df = pl.read_csv(
        path if source_bytes is None else BytesIO(source_bytes),
        separator=delimiter,
        encoding=encoding if encoding != "utf-8-sig" else "utf8",
        skip_rows=skip_rows,
        has_header=resolved_has_header,
        infer_schema_length=0,
        truncate_ragged_lines=True,
    )

    patterns = skip_trailing_patterns
    if patterns is None:
        patterns = DEFAULT_TRAILING_PATTERNS
    rows_removed = 0
    if patterns and len(df) > 0:
        df, rows_removed = _remove_trailing_rows(df, patterns)

    if len(df) > 0:
        df = _remove_repeated_headers(df)

    return ReadResult(
        df=df,
        skip_rows=skip_rows,
        rows_skipped_trailing=rows_removed,
        has_header=resolved_has_header,
        header_position_ambiguous=preamble_looks_like_data,
        header_position_ambiguous_rows=ambiguous_rows,
        header_position_ambiguous_header_cells=header_cells,
    )


def _tokenize_csv_line(line: str, delimiter: str) -> list[str]:
    """Tokenize one sample line the way ``pl.read_csv``'s real read does.

    A bare ``line.split(delimiter)`` disagrees with the real read whenever a
    field is quoted: it leaves literal quote characters in a header cell
    (``'"Date"'`` instead of ``'Date'``, so it can never equal a value in
    ``df.columns``) and splits a quoted field containing the delimiter
    (``"Coffee, large"``) into two cells instead of one. Both defects make
    ``header_position_ambiguous_header_cells``/``_rows`` diverge from the
    columns and cells the real ``pl.read_csv`` call produces, which is what
    ``disputed_row_fields`` aligns them against — so a quoted-header or
    quoted-description file silently loses its disputed-row evidence at
    every surface even though nothing leaks. ``csv.reader`` with the same
    delimiter and polars' default quote character (``"``) tokenizes
    identically to the real read. One line at a time (never the whole
    sample at once) keeps each result aligned with its own physical row
    index — ``skip_rows``/the header row are physical indices, and a
    multi-line parse could merge lines on an unterminated quote.
    """
    try:
        return next(csv.reader([line], delimiter=delimiter))
    except csv.Error:
        # Pathological quoting the real read would also choke on (e.g. a
        # delimiter that collides with the NUL-byte guard) — fall back to
        # the naive split rather than raising out of a detection helper.
        return line.split(delimiter)


def _detect_header(
    path: Path,
    encoding: str,
    delimiter: str,
    *,
    source_bytes: bytes | None = None,
    declared_date_format: str | None = None,
) -> tuple[int, bool, bool, tuple[tuple[str, ...], ...], tuple[str, ...]]:
    """Locate the header row, or determine the file is headerless.

    Samples the first 30 content lines, splits each on ``delimiter``, and
    delegates the header/headerless decision to ``_classify_header_rows`` —
    see that function for the two-outcome algorithm.

    Args:
        path: File path.
        encoding: File encoding.
        delimiter: Column delimiter.
        source_bytes: Already materialized source object to inspect.
        declared_date_format: Forwarded to ``_classify_header_rows`` — see
            ``_looks_like_data_row``'s docstring.

    Returns:
        ``(skip_rows, has_header, preamble_looks_like_data, ambiguous_rows,
        header_cells)`` — see ``_classify_header_rows``.
    """
    enc = encoding if encoding != "utf-8-sig" else "utf-8"
    lines = [
        line.lstrip("\ufeff")
        for line in _read_sample_lines(
            path,
            enc,
            n=30,
            source_bytes=source_bytes,
        )
    ]
    # A blank line becomes an empty cell list — _classify_header_rows skips
    # any row with fewer than 2 cells, so this preserves the original
    # "if not line.strip(): continue" behavior while keeping physical row
    # indices intact (skip_rows / header_row is a physical row index).
    rows = [
        [] if not line.strip() else _tokenize_csv_line(line, delimiter)
        for line in lines
    ]
    return _classify_header_rows(rows, declared_date_format)


def _classify_header_rows(
    rows: list[list[str]],
    declared_date_format: str | None = None,
) -> tuple[int, bool, bool, tuple[tuple[str, ...], ...], tuple[str, ...]]:
    """Locate the header row, or determine the sampled rows are headerless.

    Shared by every tabular reader — CSV/TSV/pipe/semicolon (``_detect_header``
    splits sample lines on the delimiter) and Excel (``_read_excel`` samples
    worksheet cell values directly) — so the header/headerless decision is
    identical across formats; only how a physical row becomes a list of raw
    cell strings differs.

    Decides between two outcomes:

    - **Header present.** The first row that reads as labels (low numeric
      ratio), does *not* itself parse as a transaction, *and* is followed by
      a data row is the header. Returns ``(row_index, True)``. Scanning the
      whole window means any number of data-like preamble rows above the
      header — opening- and closing-balance summary lines such as
      ``2026-01-01,100.00`` — are skipped rather than mistaken for the first
      row of a headerless file. The follow-by-data check is what keeps a
      footer/trailer that also reads as labels (``Downloaded On,2026-04-17``,
      sitting *below* the data in a headerless file) from winning.
    - **Headerless.** When no row qualifies as a header, the first row that
      parses as a data record (date plus numeric amount) starts the data.
      Returns ``(row_index, False)`` so the reader keeps that row. This is
      the Wells Fargo case: ``Date,Amount,*,,Description`` with no header
      line, where every row leads with a date (low numeric ratio) and so
      none reads as a header.

    Args:
        rows: The first ~30 physical rows, each a list of raw (unstripped)
            cell strings. A row's position in this list IS its physical
            skip_rows/header-row index, so callers must not drop or reorder
            rows before calling this — a blank or too-short row is skipped
            internally (via the ``len(parts) < 2`` / empty-``non_empty``
            checks below), not by the caller filtering it out beforehand.
        declared_date_format: Forwarded to every ``_looks_like_data_row`` call
            below — see that function's docstring.

    Returns:
        ``(skip_rows, has_header, preamble_looks_like_data, ambiguous_rows,
        header_cells)`` — rows to skip before the header (or before the
        first data row when headerless), whether a header row is present, a
        red flag for the header-found outcome (whether a data-like row
        precedes the chosen header), that row's own FULL positional cells
        (empty when the flag is False), and the chosen header row's own
        FULL positional cells from the SAME sample (also empty when the
        flag is False). ``ambiguous_rows[j][i]`` and ``header_cells[i]``
        name the same physical column — neither is stripped of blank
        cells, so a caller can align a disputed cell to a column name
        without guessing against the (possibly column-dropped) final
        DataFrame. The flagged row might be a genuine one- or two-line
        balance summary (the intended preamble-skip case, see the
        docstring above) — or it might be a real transaction silently
        discarded as "preamble" because a later, unrelated row happens to
        read as labels. This classifier cannot tell those apart, so it
        reports the ambiguity — and the actual disputed cells, so a caller
        can show the evidence rather than just the fact — instead of
        picking a silent winner; callers fold the flag into
        ``ReadResult.header_position_ambiguous`` so the caller surfaces a
        confirmation instead of trusting the guess. Always ``False``/empty
        for the headerless outcome and the empty-input default — a
        genuinely headerless file only ever loses trailing rows (already
        reported via ``rows_skipped_trailing``), never leading ones.
    """
    # Two passes (see docstring): find a label row followed by data, else fall
    # back to the first data row as headerless. `non_empty` (stripped, blanks
    # dropped) only ever feeds the header/data-row SCORING heuristics below —
    # `ambiguous_rows`/`header_cells` are built from `rows[i]` (the full,
    # position-preserving physical row) so a caller can align cells by index.
    # No quote-stripping here: CSV callers already tokenize with the csv
    # module (_tokenize_csv_line), which de-quotes a field itself, and Excel
    # callers pass native cell values that were never CSV-quoted to begin
    # with — a leftover .strip('"').strip("'") would instead mangle a
    # genuine quote character an Excel cell holds as real content.
    qualifying: list[tuple[int, list[str]]] = []
    for i, parts in enumerate(rows):
        if len(parts) < 2:
            continue
        non_empty = [p.strip() for p in parts if p.strip()]
        if not non_empty:
            continue
        qualifying.append((i, non_empty))

    for idx, (i, non_empty) in enumerate(qualifying):
        if _looks_like_header(non_empty) and not _looks_like_data_row(
            non_empty, declared_date_format
        ):
            # A real header sits above the data, so a data row must follow it.
            # This rejects a footer/trailer that also reads as labels (e.g.
            # "Downloaded On,2026-04-17": a date, no amount, low numeric ratio)
            # but appears after the data in a headerless file — without the
            # follow check it would win header detection and the rows above it
            # would be skipped as preamble.
            if any(
                _looks_like_data_row(later, declared_date_format)
                for _, later in qualifying[idx + 1 :]
            ):
                ambiguous_rows = tuple(
                    tuple(rows[earlier_i])
                    for earlier_i, earlier in qualifying[:idx]
                    if _looks_like_data_row(earlier, declared_date_format)
                )
                header_cells = tuple(rows[i]) if ambiguous_rows else ()
                return i, True, bool(ambiguous_rows), ambiguous_rows, header_cells
    for i, non_empty in qualifying:
        if _looks_like_data_row(non_empty, declared_date_format):
            return i, False, False, (), ()

    return 0, True, False, (), ()


def _pinned_header_is_a_transaction() -> UserError:
    """A saved format's header row is a transaction here, so a read would lose it."""
    return UserError(
        "The saved format reads one of this file's transactions as its header row.",
        code=error_codes.IMPORT_SAVED_FORMAT_MISMATCH,
        hint=(
            "Import the file again without naming a saved format, so MoneyBin "
            "detects the layout."
        ),
    )


def _row_looks_like_data_at(
    path: Path,
    encoding: str,
    delimiter: str,
    row_index: int,
    *,
    source_bytes: bytes | None = None,
    declared_date_format: str | None = None,
) -> bool:
    """Return True if the physical row at ``row_index`` parses as a transaction.

    Defense-in-depth check on the row an explicit ``skip_rows`` override is
    about to consume as a header — that path sets ``has_header=True`` with no
    safety check of its own (unlike auto-detection). A row that both is treated
    as a header AND parses as a data record is a red flag: a real transaction
    may be about to be silently dropped.

    Args:
        path: File path.
        encoding: File encoding.
        delimiter: Column delimiter.
        row_index: Zero-based physical line index to check.
        source_bytes: Already materialized source object to inspect.
        declared_date_format: Forwarded to ``_looks_like_data_row`` \u2014 see
            that function's docstring.

    Returns:
        True when the row at ``row_index`` parses as a transaction record.
    """
    enc = encoding if encoding != "utf-8-sig" else "utf-8"
    lines = _read_sample_lines(
        path,
        enc,
        n=row_index + 1,
        source_bytes=source_bytes,
    )
    if row_index >= len(lines):
        return False
    # lstrip a leading BOM: a utf-8-sig file is decoded as utf-8 here
    # (polars-compatible), so physical line 0 may retain it.
    parts = _tokenize_csv_line(lines[row_index].lstrip("\ufeff"), delimiter)
    non_empty = [p.strip() for p in parts if p.strip()]
    return _looks_like_data_row(non_empty, declared_date_format) if non_empty else False


def _looks_like_data_row(
    cells: list[str], declared_date_format: str | None = None
) -> bool:
    """Return True if a row already parses as a transaction record.

    A genuine data row carries both a parseable date and a parseable amount; a
    header row carries neither (``Date``/``Amount`` are labels, not values).
    Used to detect headerless files before the first row is consumed as a
    header. Reuses ``detect_date_format`` and ``parse_amount_str`` so date and
    amount recognition stay coherent with the rest of the tabular pipeline.

    Args:
        cells: Non-empty, unquoted cell strings from one row.
        declared_date_format: A caller-declared format (``--date-format``, a
            matched/reviewed format's own ``date_format``) scored alongside
            the built-in ``_DATE_FORMATS`` list. Without this, a genuinely
            headerless file whose dates use a format outside that list (e.g.
            ``%Y%m%d``) has no row that reads as data, so the classifier falls
            back to eating row 0 as a header with no way to recover it — an
            explicit declaration is a strong enough signal to recognize the
            row without a confirm (design-principles.md, "Magic stays
            visible": calibrated to certainty, not silent guessing).

    Returns:
        True when a date cell and an amount cell exist at different positions.
    """
    # Pair a date with an amount in a different cell: under a declared compact
    # format one cell can parse as both and must not count twice
    # ("Statement date,20260131"), while a real amount may also parse as a
    # date ("260105,151215").
    date_idx = {
        i
        for i, c in enumerate(cells)
        if detect_date_format([c], declared_format=declared_date_format)[0] is not None
    }
    if not date_idx:
        return False
    amount_idx = {i for i, c in enumerate(cells) if _is_amount(c)}
    return any(i != j for i in date_idx for j in amount_idx)


def _looks_like_header(cells: list[str]) -> bool:
    """Return True if a row reads as a header rather than a data record.

    A header carries mostly non-amount labels (``Date``, ``Amount``,
    ``Description``), so few of its cells parse as amounts.

    Args:
        cells: Non-empty, unquoted cell strings from one row.

    Returns:
        True when the row has at least two cells and fewer than half parse as
        amounts.
    """
    if len(cells) < 2:
        return False
    amount_count = sum(1 for c in cells if _is_amount(c))
    return amount_count / len(cells) < 0.5


def _is_amount(s: str) -> bool:
    """Return True if the string parses as a transaction amount.

    Reuses ``parse_amount_str`` — the importer's amount parser — so header
    detection recognizes exactly the formats the loader does: parentheses
    negatives (``(42.50)``), DR/CR suffixes, currency symbols, and thousands
    separators, not a narrower float-only subset. Probes with the ``us``
    convention (as ``column_mapper`` does); the boolean result is
    format-agnostic, since european-formatted values still parse non-None.

    Args:
        s: Cell string to test.

    Returns:
        True if the cell parses as an amount.
    """
    return parse_amount_str(s, "us") is not None


def _remove_trailing_rows(
    df: pl.DataFrame, patterns: list[str]
) -> tuple[pl.DataFrame, int]:
    """Remove trailing rows matching regex patterns, scanning from end.

    Args:
        df: Input DataFrame.
        patterns: List of regex patterns to match against row values.

    Returns:
        Tuple of (trimmed DataFrame, number of rows removed).
    """
    if len(df) == 0 or not patterns:
        return df, 0

    compiled = [re.compile(p, re.IGNORECASE) for p in patterns]
    first_col = df.columns[0]
    values = df[first_col].to_list()

    remove_from = len(values)
    for i in range(len(values) - 1, -1, -1):
        val = str(values[i]) if values[i] is not None else ""
        row_str = ",".join(
            str(df[col][i]) if df[col][i] is not None else "" for col in df.columns
        )
        if any(p.search(val) or p.search(row_str) for p in compiled):
            remove_from = i
        else:
            break

    if remove_from < len(values):
        removed = len(values) - remove_from
        return df.head(remove_from), removed
    return df, 0


def _remove_repeated_headers(df: pl.DataFrame) -> pl.DataFrame:
    """Remove rows that duplicate the header row (paginated exports).

    Args:
        df: Input DataFrame.

    Returns:
        DataFrame with repeated header rows removed.
    """
    if len(df) == 0:
        return df
    headers_lower = [c.lower() for c in df.columns]
    mask = [True] * len(df)
    first_col = df.columns[0]
    first_col_values = df[first_col].cast(pl.Utf8).to_list()
    for i, val in enumerate(first_col_values):
        if val is not None and val.lower() == headers_lower[0]:
            row_values = [
                str(df[col][i]).lower() if df[col][i] is not None else ""
                for col in df.columns
            ]
            if row_values == headers_lower:
                mask[i] = False
    return df.filter(pl.Series(mask))


# fastexcel renders a native Excel date cell as "2026-01-01 00:00:00", because
# Excel has no separate date type. Matching only the midnight time keeps this to
# that one case: a non-midnight time means the cell held a real timestamp, not a
# date, so it is left alone rather than truncated.
_EXCEL_MIDNIGHT_DATETIME_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}) 00:00:00$")


def _normalize_mapped_date_cells(
    df: pl.DataFrame, columns: list[str], target_format: str | None
) -> pl.DataFrame:
    """Rewrite exactly the native-midnight cells in mapped date columns.

    Matches ``_EXCEL_MIDNIGHT_DATETIME_RE`` per cell — the shape a native
    Excel date renders as — and re-renders the captured date into
    ``target_format`` (bare ISO when ``target_format`` is ``None``, since no
    format is known yet). A cell whose captured date fails to parse
    (calendar-invalid, e.g. day 30 in February) is left byte-identical
    rather than raising. Every other cell — already-correct text, a
    non-midnight timestamp, anything not matching the pattern — passes
    through untouched. Unlike a column-wide regex collapse followed by a
    separate ISO-rescan, this never re-touches a cell the rewrite didn't
    itself produce, so a dirty or ambiguous cell that was never native
    cannot get silently reparsed under a different format.
    """
    for column in columns:
        if column not in df.columns:
            continue
        rewritten: list[str | None] = []
        for value in df[column].to_list():
            if value is None:
                rewritten.append(value)
                continue
            match = _EXCEL_MIDNIGHT_DATETIME_RE.match(value)
            if match is None:
                rewritten.append(value)
                continue
            iso_date = match.group(1)
            if target_format is None:
                rewritten.append(iso_date)
                continue
            try:
                parsed = datetime.datetime.strptime(iso_date, "%Y-%m-%d")
            except ValueError:
                rewritten.append(value)
                continue
            rewritten.append(parsed.strftime(target_format))
        df = df.with_columns(pl.Series(column, rewritten, dtype=pl.Utf8))
    return df


def mapped_date_columns(
    field_mapping: dict[str, str] | None,
) -> tuple[str | None, list[str]]:
    """Split a field mapping into (transaction_date's column, other date columns).

    The one place every ``normalize_excel_date_columns_for_detection``/
    ``_after_mapping`` caller gets this list from, so it can't drift per
    call site again.
    """
    if not field_mapping:
        return None, []
    primary = field_mapping.get(DATE_TYPED_TABULAR_FIELDS[0])
    others = [
        field_mapping[f] for f in DATE_TYPED_TABULAR_FIELDS[1:] if f in field_mapping
    ]
    return primary, others


def normalize_excel_date_columns_for_detection(
    df: pl.DataFrame, *, file_type: str, date_format: str | None
) -> pl.DataFrame:
    """Return a normalized COPY of every date-shaped column, for detection only.

    Never mutates the caller's real frame, and the result must never be
    imported or shown as a sample — it exists solely so date-shaped content
    is recognizable to ``map_columns``'s content-based discovery and to
    ``detect_date_format`` (``_DATE_FORMATS`` is date-only, so a native
    Excel cell's raw ``"<date> 00:00:00"`` text defeats both). The real
    frame stays untouched until ``normalize_excel_date_columns_after_
    mapping`` renders it, once, against the FINAL mapping and format.

    No-op for non-Excel file types. Renders EVERY string column's midnight-
    shaped cells (``_normalize_mapped_date_cells``, unscoped by mapping or
    column identity) rather than pre-selecting candidates: a column-
    selection probe (a native-type scan, a majority-shape gate) is
    itself a source of false negatives — a blank spacer column that shifts
    physical indices, a column split between native and text rows that
    fails a strict-majority gate — and this function's only consumer is
    choosing what to render, which the per-cell rule already limits to
    genuinely midnight-shaped text. A vectorized ``str.contains`` any-check
    skips the per-cell Python loop entirely for a column with no candidate
    cell, so a wide, all-text file pays no extra cost for this scan.
    """
    if file_type != "excel":
        return df
    candidates = [
        col
        for col in df.select(cs.string()).columns
        if df[col].drop_nulls().str.contains(_EXCEL_MIDNIGHT_DATETIME_RE.pattern).any()
    ]
    if not candidates:
        return df
    return _normalize_mapped_date_cells(df, candidates, date_format)


def normalize_excel_date_columns_after_mapping(
    df: pl.DataFrame,
    *,
    file_type: str,
    field_mapping: dict[str, str] | None,
    date_format: str | None,
) -> pl.DataFrame:
    """Render the real frame's date columns, exactly once, against the FINAL mapping.

    This is the ONLY function that ever mutates the frame that gets
    imported or shown as a post-render sample. Every one of the three
    ``read_file`` callers (``import_service.py``'s ``_import_tabular``, the
    MCP ``import_preview`` tool, the CLI ``import preview`` command)
    calls this once column mapping and the effective date format are both
    fully resolved — never before. Because the real frame was never touched
    by ``normalize_excel_date_columns_for_detection`` (which only ever
    normalized a throwaway copy), every mapped column here is still in its
    original native/text shape regardless of whether the caller named it
    up front or ``map_columns`` only aliased it in later, so this one call
    is always sufficient — no second pass, no "did the first pass already
    touch this column" bookkeeping.

    Anything that reads the imported frame's date-column text — override
    validation, confirmation-gate samples, preview sample_values, a
    persisted reviewed plan — must run AFTER this call, or it sees
    pre-render native/mixed text instead of what actually gets imported.
    """
    if file_type != "excel":
        return df
    date_column, additional_date_columns = mapped_date_columns(field_mapping)
    mapped_columns = ([date_column] if date_column else []) + additional_date_columns
    if not mapped_columns:
        return df
    return _normalize_mapped_date_cells(df, mapped_columns, date_format)


# The text fastexcel renders for a native Excel date or datetime cell. Anchored
# so a description that merely contains a date is never rewritten.
_EXCEL_DATETIME_TEXT = re.compile(r"^(\d{4}-\d{2}-\d{2}) \d{2}:\d{2}:\d{2}(\.\d+)?$")


def _excel_cell_text(value: str | None) -> str:
    """Render one sampled cell as the text the header classifier expects.

    ``_DATE_FORMATS`` is date-only, so a native date's time suffix would hide
    every transaction from ``_looks_like_data_row`` and a headerless sheet would
    lose its first row as the header. Only the sample is affected, never the
    values that are imported.
    """
    if value is None:
        return ""
    match = _EXCEL_DATETIME_TEXT.match(value)
    return match.group(1) if match else value


def _excel_sample_rows(
    path: Path,
    sheet_name: str,
    *,
    source_bytes: bytes | None = None,
    n: int = 30,
) -> list[list[str]]:
    """Read the first ``n`` physical rows of an Excel sheet as cell strings.

    Blank rows are kept, leading ones included, because callers use a row's
    position as the sheet's own row index: polars drops blank rows by default,
    and fastexcel starts at the first used row unless ``skip_rows`` is explicit.
    """
    sample = pl.read_excel(
        path if source_bytes is None else BytesIO(source_bytes),
        sheet_name=sheet_name,
        has_header=False,
        infer_schema_length=0,
        drop_empty_rows=False,
        drop_empty_cols=False,
        read_options={"header_row": None, "skip_rows": 0, "n_rows": n},
    )
    return [[_excel_cell_text(v) for v in row] for row in sample.iter_rows()]


def _excel_row_looks_like_data_at(
    path: Path,
    sheet_name: str,
    row_index: int,
    *,
    source_bytes: bytes | None = None,
    declared_date_format: str | None = None,
) -> bool:
    """Return True if the physical row at ``row_index`` parses as a transaction.

    The Excel counterpart of ``_row_looks_like_data_at``: it checks the row an
    explicit ``skip_rows`` is about to consume as a header.
    """
    rows = _excel_sample_rows(
        path, sheet_name, source_bytes=source_bytes, n=row_index + 1
    )
    if row_index >= len(rows):
        return False
    non_empty = [c.strip() for c in rows[row_index] if c.strip()]
    return _looks_like_data_row(non_empty, declared_date_format) if non_empty else False


def _excel_sheet_names(
    path: Path, *, source_bytes: bytes | None = None
) -> tuple[str, ...]:
    """Every sheet name, in the workbook's own order."""
    import fastexcel

    return tuple(
        fastexcel.read_excel(path if source_bytes is None else source_bytes).sheet_names
    )


def default_excel_sheet(path: Path, *, source_bytes: bytes | None = None) -> str:
    """The sheet read when the caller names none: the one with the most rows."""
    import fastexcel

    workbook = fastexcel.read_excel(path if source_bytes is None else source_bytes)
    names = workbook.sheet_names
    if len(names) == 1:
        return names[0]

    def row_count(name: str) -> int:
        # An explicit skip_rows counts from the sheet's top, not its first used row.
        return workbook.load_sheet(
            name, header_row=None, skip_rows=0, dtypes="string"
        ).total_height

    return max(names, key=row_count)


def _read_excel(
    path: Path,
    info: FormatInfo,
    *,
    skip_rows: int | None = None,
    sheet: str | None = None,
    source_bytes: bytes | None = None,
    has_header: bool | None = None,
    declared_date_format: str | None = None,
) -> ReadResult:
    """Read an Excel (.xlsx or .xls) file.

    Shares header/headerless detection with the CSV/TSV/pipe/semicolon path
    via ``_classify_header_rows`` — see that function for the algorithm.

    Args:
        path: File path.
        info: Format detection result (unused for Excel, kept for API consistency).
        skip_rows: Explicit header-row index (overrides auto-detection).
            With has_header=False, this is the start-of-data row index instead.
        sheet: Sheet name to read. If None, picks the sheet with the most rows.
        source_bytes: Already materialized workbook object to parse.
        has_header: Persisted header decision; None runs detection.
        declared_date_format: Caller-declared date format forwarded to header
            detection — see ``_looks_like_data_row``'s docstring.

    Returns:
        ReadResult with the parsed DataFrame and sheet metadata.
    """
    sheet_used = sheet or default_excel_sheet(path, source_bytes=source_bytes)

    # Explicit skip_rows implies a header at that row; auto-detection both
    # locates the header and decides whether the sheet has one at all — same
    # contract as _read_text.
    explicit_skip = skip_rows is not None
    resolved_has_header = True
    preamble_looks_like_data = False
    ambiguous_rows: tuple[tuple[str, ...], ...] = ()
    header_cells: tuple[str, ...] = ()
    if skip_rows is None:
        (
            skip_rows,
            resolved_has_header,
            preamble_looks_like_data,
            ambiguous_rows,
            header_cells,
        ) = _classify_header_rows(
            _excel_sample_rows(path, sheet_used, source_bytes=source_bytes),
            declared_date_format,
        )
    elif has_header is not None:
        resolved_has_header = has_header

    # header_row is the sheet's own absolute row index, and skip_rows here
    # means "skip this many rows, then start reading" — passing skip_rows as
    # header_row (headered) or as skip_rows with header_row=None (headerless)
    # lets fastexcel's own header-dedup and type-coercion handle the read,
    # rather than re-implementing it against a manually sliced DataFrame.
    read_options = (
        {"header_row": skip_rows}
        if resolved_has_header
        else {"header_row": None, "skip_rows": skip_rows}
    )
    df = pl.read_excel(
        path if source_bytes is None else BytesIO(source_bytes),
        sheet_name=sheet_used,
        has_header=resolved_has_header,
        infer_schema_length=0,
        read_options=read_options,
    )
    # Native-date column rendering (normalize_excel_date_columns_for_
    # detection / _after_mapping) does NOT run here. It needs Stage 3's
    # resolved column mapping and effective date format to decide
    # correctly, and neither is known during this read — see those
    # functions' docstrings. The caller (import_service.py's
    # _import_tabular) applies them after Stage 3, before/after map_columns
    # respectively.

    if (
        explicit_skip
        and resolved_has_header
        and _excel_row_looks_like_data_at(
            path,
            sheet_used,
            skip_rows,
            source_bytes=source_bytes,
            declared_date_format=declared_date_format,
        )
    ):
        raise _pinned_header_is_a_transaction()

    return ReadResult(
        df=df,
        skip_rows=skip_rows,
        sheet_used=sheet_used,
        sheet_names=_excel_sheet_names(path, source_bytes=source_bytes),
        has_header=resolved_has_header,
        header_position_ambiguous=preamble_looks_like_data,
        header_position_ambiguous_rows=ambiguous_rows,
        header_position_ambiguous_header_cells=header_cells,
    )


def _read_parquet(path: Path, *, source_bytes: bytes | None = None) -> ReadResult:
    """Read a Parquet file.

    Args:
        path: File path.
        source_bytes: Already materialized Parquet object to parse.

    Returns:
        ReadResult with the parsed DataFrame.
    """
    df = pl.read_parquet(path if source_bytes is None else BytesIO(source_bytes))
    # Columnar formats carry column names in schema metadata — no data row is
    # consumed as a header, so has_header=False keeps rows_in_file == len(df).
    return ReadResult(df=df, has_header=False)


def _read_feather(path: Path, *, source_bytes: bytes | None = None) -> ReadResult:
    """Read a Feather/Arrow IPC file.

    Args:
        path: File path.
        source_bytes: Already materialized Feather object to parse.

    Returns:
        ReadResult with the parsed DataFrame.
    """
    df = pl.read_ipc(path if source_bytes is None else BytesIO(source_bytes))
    # Schema-typed like parquet — column names are metadata, not a header row.
    return ReadResult(df=df, has_header=False)
