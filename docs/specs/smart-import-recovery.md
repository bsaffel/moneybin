# Feature: Import Recovery

> Companions: [`smart-import-pdf.md`](smart-import-pdf.md) (the extraction
> ladder this spec extends; **amends its Requirements 5, 9, 11 and 18**),
> [`pdf-disclosure-consent.md`](pdf-disclosure-consent.md) (consent before any
> content reaches an AI host; unchanged),
> [`smart-import-confirmation.md`](smart-import-confirmation.md)
> (`import_confirm`), [`smart-import-inbox.md`](smart-import-inbox.md).

## Status
<!-- draft | ready | in-progress | implemented -->
in-progress

## Goal

Every file a person imports ends in one of two places: its data is loaded and
checked, or the person knows why it was not and what to do next. Reading locally
always comes first. AI help is offered after a local failure, never assumed.

## Background

A drain of 42 credit-card statements with one layout loaded 0 transactions:

- **35 were read correctly and then stopped.** Each asked for the same sign
  confirmation, and each preview showed the first three rows. Credits are
  printed first, so most previews showed only negative amounts and looked wrong.
- **7 were near misses saved as junk.** Between 1 and 5 rows per file had an
  extra gap in the description, or one row was older than the date limit. One
  such row rejected the whole transaction table. The seed fallback then saved
  the payment calendar and notice boxes, and marked the import `complete`.

One saved layout reads all 42 once those two limits are fixed. The lesson is
that a layout needs solving once, and that the failure path matters as much as
the parser.

What exists today and stays: local extraction, saved layouts in
`app.pdf_formats`, balance reconciliation, consent before disclosure, redaction
of parsed Critical fields, and the assisted bridge, which returns a layout that
MoneyBin re-runs and reconciles itself.

What is missing:

| Gap | Where |
|---|---|
| A statement that cannot be read is seeded and reported `complete` | `ImportService._import_pdf` falls through to `write_pdf_seed` |
| Lines the executor cannot parse are skipped without a record | `execute_recipe` |
| The person is told neither the reason nor the choices | CLI and inbox results |
| Files in `pending/` are never retried after their layout is confirmed | `InboxService.enumerate` scans `inbox/` only |
| There is no safe way to report an unreadable file | none |

## Requirements

### Outcomes

1. **Five outcomes, for every file type and surface.** Each result carries
   exactly one:

   | Outcome | Meaning | Inbox folder |
   |---|---|---|
   | `imported` | Transactions loaded and checked | `processed/` |
   | `needs_decision` | Read correctly; a person must confirm something | `pending/` |
   | `needs_help` | Looks like a statement; could not be read | `failed/` |
   | `kept_as_tables` | Not a statement; its tables are queryable | `processed/` |
   | `unsupported` | Nothing readable, such as a scan with no text | `failed/` |

   A PDF with a text layer but no tables is `needs_help` when it looks like a
   statement, meaning it has card disclosures or a transaction header. It is
   `unsupported` when it does not look like a statement or has no text layer.

2. **A statement is never seeded.** Only `no_transaction_table`, with no
   credit-card disclosures and no transaction header, may reach
   `write_pdf_seed`. Every other routing failure is `needs_help`, on the CLI, MCP
   and inbox alike. This covers `no_rows` and `unsupported_number_format`, which
   can seed today.
3. **Counts agree.** The surface result and `app.import_log` report the same row
   count and say whether the rows are transactions or table rows.
   `needs_help` writes no raw rows and never records `complete`.
   One case is `needs_help` yet records `complete`, and the inbox files it under
   `failed/`: an OFX file with accounts or balances but no transactions, which
   loads them. A PDF statement whose transactions were all imported before is
   `imported` with 0 rows. A file the log already holds loads nothing, writes no
   log row and is reported as `already_imported`, a success on every surface.

### Local reading

4. **Local first, with no exception.** No consent request, AI call or report is
   offered until the local strategies for that file have finished.
5. **Try more than one local reading.** MoneyBin runs a fixed, ordered list of
   strategies and keeps the candidates that pass every check:
   - the rows reconcile to the printed opening and closing balances within
     $0.01;
   - they match the printed section totals, where the statement has them;
   - every date falls inside the allowed window around the statement period; and
   - no line that starts with a date and ends with an amount is left
     unexplained.
6. **Disagreement is a failure.** If two candidates pass with different rows, the
   result is `needs_help` with reason `ambiguous_reading`. MoneyBin does not
   choose between them.
7. **One bad row does not hide the rest.** A row that cannot be placed is
   recorded, not skipped. The file still does not load, but the diagnosis names
   that row instead of rejecting the table without a reason.

Reconciliation proves the amounts. It does not prove dates, descriptions, or
which direction is spending. That is why requirement 5 checks dates and
unexplained lines separately, and why the sign confirmation stays.

### Decisions

8. **Ask once per layout.** When several files in one run share a layout
   fingerprint and the same question, MoneyBin asks once and states how many
   files are waiting on it, on the CLI, in MCP results and in the pending
   sidecar. Only PDF sign-convention questions group; account, AI-assistance
   and bridge questions stay per file. Files share a question when the layout,
   the proposed convention and the prior convention all match. The layout is
   named by `layout_key`, a hash of the fingerprint. A layout that
   requirement 11 will not save has no key and is never grouped. The answer
   loads the file it names, then requirement 9 retries the others that wait in
   `pending/`. Files named on a command line from outside `pending/` are not
   retried. A sign question names the direction to choose and is never offered
   as `--accept` alone.
9. **Finish the rest.** After a PDF imports, MoneyBin retries two sets of files
   in `pending/`. One refresh then covers the imported file and every retry.
   - **Same layout.** Files whose sidecar asks the sign question for the imported
     file's `layout_key`, once that layout is saved.
   - **Same card.** Files whose sidecar asks the account question and records the
     same institution and last four, when the import carried a person's answer.
     The layout does not matter, nor does whether it was saved: `save_format` is
     not a choice about the account. A file of the same card waiting on another
     layout's sign question keeps waiting.
   - **Where.** `import confirm`, `import files` with one path, and the MCP
     tools `import_confirm` and `import_files` with one path. A call with
     several paths retries nothing.
   - **Trigger.** The saved layout for the first set, the person's answer for the
     second. A run can stop early because the inbox is locked, the time limit
     passed or an error occurred. The files it did not reach stay in `pending/`.
     Importing any one of a layout's files retries the rest of that layout, and
     answering any one of a card's files retries the rest of that card. Accounts
     are settled only by an answer (see Accounts).
   - **Each file.** Every check in requirement 5 still runs. A success moves to
     `processed/`. A file that raises a different question, such as which
     account it belongs to, stays in `pending/` with that question. A failure
     moves to `failed/` with an error sidecar. An error in the database or the
     machine, not the file, stops the run and leaves the files in `pending/`.
   - **Accounts.** One approval also puts waiting statements of the same card
     into the imported file's account. A waiting statement joins it only when:
     - the import carried a person's answer: a confirmed or chosen sign, or an
       account. A plain import of a waiting file binds no other file, and neither
       does an AI recipe that nobody confirmed. A bare `--accept` counts only
       when the statement had asked a question; accepting one that asked nothing
       loads no other file;
     - both print the same last four and the same institution, and the PDF
       issuer detector recognizes that institution as a whole word (an unknown
       issuer never matches, and "Purchases" is not Chase);
     - it prints only the last four, or exactly the letters and digits the
       imported file prints, ignoring mask characters. Anything longer that the
       imported file did not print, such as `SAV-1234` after `1234`, could be
       another account with that ending, so it asks, whatever order the files
       run in;
     - its account type is not known to differ from the imported file's. A
       printed type MoneyBin does not recognize counts as different from any
       other type. A
       savings statement does not join a credit card with the same institution
       and last four; it keeps asking. A statement that prints no type still
       matches on institution and last four;
     - any account name it prints is one the imported file also prints, or the
       confirmed account's own name. Names
       are cleaned of account numbers and compared without case or punctuation.
       A file that prints none passes;
     - no other account is proposed for it; and
     - the account name it prints, if any, resembles no other account's name.
       This holds even when that account states a different last four, and covers
       accounts loaded since the last refresh. Those are read from
       `app.account_names`, for account ids with an accepted link.

     A statement already linked to an account keeps that account. Any other
     statement with an account question stays in `pending/` with it. A different
     last four is not covered: another card's first statement can load as its own
     new account, and the retry never adds it to the confirmed one.

     The account question itself, in the CLI and over MCP, says how many other
     files the answer may load.
   - **Not retried.** With `--no-save-format`, or for a layout requirement 11 will
     not save, no file is retried for its layout; files of the same card still
     are. Under `--no-save-format` (`save_format=false`), those retries save no
     layout either. A sidecar with no `layout_key` is never retried for its layout. One that
     records no card, as those written before this rule do, is never retried for
     its card and is answered on its own.
   - **Result.** It lists every file retried and every file still waiting. A
     file bound under the approval names the account it went into.

   The imported PDF itself moves from `pending/` to `processed/` whether or not
   its layout was saved.
10. **Show representative rows.** A sign preview contains positive and negative
    rows when both exist, includes a payment row when one is recognized, and
    gives the count of each.
11. **Do not save a layout that could match another issuer.** A fingerprint
    with an unknown issuer and no printed transaction headers is not saved.
    Printed means the fingerprint's headers appear as written in the document,
    so headers MoneyBin synthesizes under different names (for example, from a
    wrapped header) do not count. The file can still load, with no format
    name. A format saved for such a layout before this rule still replays, but
    first contact never overwrites it, even with a corrected bridge recipe,
    because the failing statement may belong to another issuer.

### Diagnosis

12. **MoneyBin states the reason itself.** Every `needs_help` result carries a
    diagnosis built locally, without AI:
    - a reason code from a closed list (`ReasonCode` in
      `services/import_diagnosis.py`); a reason outside it becomes
      `unrecognized`;
    - the stage that failed: text, table, dates, amounts or balances. It is
      empty when reading the file is not what failed, such as a refused option
      or a database error while saving;
    - for row-level failures, where each row is and the cause. A PDF row has a
      page and a line on that page. A CSV or Excel row has its data row number,
      counted from the first row under the header, because the reader does not
      know the file's own line number; and
    - counts: rows read, rows not placed, and whether balances were found. A
      count is empty when the import stopped before it was known.
13. **The diagnosis has two views.** The terminal may show the person the
    unreadable line from their own file. MCP results, logs, sidecars and reports
    carry only the content-free fields in requirement 12, because an MCP result
    reaches an AI host. A report adds the fields of requirement 17, which are
    also content-free.

### Choices

14. **Offer choices in this order.** Each `needs_help` result lists the ones that
    apply, with the exact command or tool call. For a password-protected PDF,
    saving a copy without the password comes before these:
    1. **Download a CSV or OFX file** from the institution. It avoids PDF
       reading altogether and sends nothing anywhere.
    2. **Use AI help.** This starts the existing consent flow and says what will
       be sent and to whom. A local model becomes a second form of this choice
       when that support ships.
    3. **Report the problem** (requirements 17 to 21).
    4. **Leave it.** The file stays in `failed/` and nothing more is written. The
       choice says when accounts or balances were already saved.
15. **Nothing is chosen for the person.** An agent presents the choices. It does
    not pick one, and a drain never starts AI help.
16. **AI results pass the same checks.** MoneyBin re-runs the returned layout and
    applies requirement 5. The layout is saved, so later files are read locally.
    A result that fails is `needs_help` again, with the new reason.

### Problem reports

17. **MoneyBin writes the report.** It is assembled from a fixed list of fields,
    and no free text from the file or an agent can enter it:
    - MoneyBin version, operating system and file type;
    - reason code, stage and, if chosen, the suspected cause;
    - page count, row counts, and the page and line number of unplaced rows;
    - the masked shape of the first five unplaced rows (below);
    - column headings, only where they match MoneyBin's built-in vocabulary,
      otherwise `other`; and
    - which card disclosures and balance labels were recognized.

    A **masked shape** shows how a line is laid out, not what it says. Cell types
    alone cannot show that a bank prints `CR` after a credit, or that a wide gap
    split a description, so they are not enough to fix the layout from.

    ```text
    Printed:  03/14  JOES COFFEE   SHOP     1,204.50 CR
    Report:   MM/DD | WORD WORD | WORD | AMOUNT CR
    ```

    Each part of the line becomes one of these, in the order printed:

    | Printed | In the report |
    |---|---|
    | A date | Its pattern, from the date formats MoneyBin knows, such as `MM/DD` |
    | An amount | `AMOUNT`, whatever its size |
    | A sign mark on or beside an amount | The mark, from a fixed list, such as `-`, `( )` or `CR` |
    | Any other text containing a digit | `NUMBER` |
    | Any other word | `WORD` |
    | A gap wide enough to separate columns, or a CSV or Excel cell boundary | `\|` |

    A word MoneyBin recognizes elsewhere, such as a balance label, is still
    `WORD`, because a merchant can be named "New Balance". A failure with no
    unplaced rows has no shape to show.
18. **What a report never contains:** amounts, dates, descriptions, names, file
    names or paths, account digits, file or layout hashes, or text from the file
    other than the sign marks in requirement 17. The person may replace a `WORD`
    with what was printed before submitting, after a warning that the issue is
    public. MoneyBin and an agent never do.
19. **An agent may suggest the cause.** After consent, the agent can select a
    `suspected_cause` from a closed list, such as `split_description`,
    `multi_line_row`, `unfamiliar_balance_label` or `non_us_numbers`. Its
    explanation goes to the person, not into the report.
20. **The institution is left out by default.** A public issue ties the reporter's
    GitHub account to the institution. The person can add the name after reading
    that warning.
21. **The person submits it.** MoneyBin shows the full text and offers a link to a
    pre-filled GitHub issue. It sends nothing itself, and an agent may not submit
    the issue without the person's approval of that exact text.

### Statements without balances

22. **Use other printed evidence first.** A running balance, or printed totals
    for credits and charges, can stand in for opening and closing balances.
23. **Otherwise, a person reviews the rows.** When a statement prints nothing to
    check against, the result is `needs_decision`. It shows the row count, the
    date range, the totals of positive and negative amounts, and every row on
    request. Accepting loads the rows with `balance_validated` left `NULL`. An
    agent cannot accept it, and the layout is not saved, so the next file is
    reviewed too.

### Other file types

24. **The outcome, count, diagnosis and report rules apply to CSV, Excel, OFX and
    the other supported formats.** Their existing confirmation steps map to
    `needs_decision`. AI help stays PDF-only until failures in other formats show
    it is needed.

### Files that load but look wrong

25. **A loaded file can be reported too.** `import diagnose <path> --report`
    also works on a file that would load, or that is `already_imported`. It reads
    the file again and loads nothing. The report adds two things:
    - what looks wrong, from a closed list: `missing_row`, `extra_row`,
      `wrong_value`, `wrong_sign` or `balance`; and
    - the masked shape of up to five lines it concerns, and whether MoneyBin read
      each one as a transaction.

    **The assistant prepares it.** The person says what is wrong in their own
    words, such as "that payment shows as an expense". The agent picks the value
    from the list and points to the lines, by transaction id, or by date and
    amount for a missing row. MoneyBin finds those lines in the file itself. It
    uses the date and amount only to search, and never puts them in the report.
    The agent gets masked shapes, not the printed lines. An agent that notices a
    problem first may suggest a report.

    **The person decides.** They approve the exact text and submit it, as in
    requirement 21. Without an assistant, the terminal takes the same two answers
    as options and lists the file's own lines with their numbers. Requirements 17
    to 21 apply unchanged.
26. **A skipped balance says so.** When a PDF statement loads but its opening or
    closing balance is not recorded, the result names which one and why:
    `unreadable_sign` or `no_period_date`. It then offers the report, which
    includes the masked shape of that balance's line when it was found. The
    outcome stays `imported` and the exit status does not change. Today only a
    metric records the skip.

## Flow

```mermaid
flowchart TD
    A[File] --> B{Readable text?}
    B -- no --> U[unsupported + reason]
    B -- yes --> C{Looks like a statement?}
    C -- no --> N{Any tables?}
    N -- yes --> T[kept_as_tables]
    N -- no --> U
    C -- yes --> D[Run local strategies]
    D --> E{One reading passes every check?}
    E -- yes --> F{Anything to confirm?}
    F -- no --> I[imported]
    F -- yes --> G[needs_decision: ask once per layout]
    G -- confirmed --> I
    E -- no --> H[needs_help: reason + choices]
    H --> J[CSV or OFX download]
    H --> K[Consent, then AI help]
    H --> L[Report the problem]
    K --> M[MoneyBin re-runs the returned layout]
    M --> E
```

## Data model

The extracted document keeps the source page of each text line. Today it records
pages for ruled tables only, so a diagnosis could not name one.

No new tables. Two additions to `app.import_log`, both nullable and appended
last:

| Column | Type | Purpose |
|---|---|---|
| `outcome` | `VARCHAR` | One of the five outcomes (shipped in V083) |
| `diagnosis` | `JSON` | The content-free fields of requirement 12 (not yet shipped) |

`outcome` is orthogonal to `status`, which keeps its lifecycle
(`importing`, `complete`, `partial`, `failed`, `reverted`). Every import writes
it when it finishes: `imported`, `kept_as_tables`, `needs_help` or
`unsupported`. `needs_decision` is reserved for the confirmation steps of
requirement 24 and is not yet written. A fresh database enforces the five values
with a `CHECK`. DuckDB cannot add a `CHECK` to an existing column, so an upgraded
database holds the plain column and `ImportLogRepo` rejects any other value on
write.

V083 backfills old rows from `status` alone: `complete`, `partial` and
`reverted` rows from non-PDF sources become `imported`, `failed` rows become
`needs_help`, and PDF `complete` rows and in-flight rows stay `NULL` because
status cannot say whether a PDF held transactions or seeded table rows.
Backfilled counts are untouched. One historical change: OFX rows logged
`rows_imported` as accounts plus transactions plus balances. New OFX imports log
transactions only, so the log and the result agree (requirement 3).
An OFX file that loads accounts or balances but no transactions logs
`needs_help` with `rows_imported = 0`, like a CSV or PDF with no transactions;
its `status` stays `complete` because those rows did land and stay revertable.

A file MoneyBin tried to read and could not leaves one `app.import_log` row with
`status = 'failed'`, its outcome and `rows_imported = 0`, from `import files`,
`import_files`, `import confirm`, `import_confirm` and the inbox drain:

| File | Outcome |
|---|---|
| Corrupt OFX | `needs_help` |
| Corrupt, empty or header-only CSV or Excel | `needs_help` |
| CSV or Excel that fails while its rows are written; neither raw table keeps any | `needs_help` |
| PDF that cannot be opened, or a statement that cannot be read | `needs_help` |
| PDF whose layout MoneyBin fails to work out because of its own error (reason `unrecognized`) | `needs_help` |
| PDF with no text layer, or no tables and no sign of a statement | `unsupported` |

The row survives the rollback of a failed `import_confirm`, and it does not make
a later attempt on the same file a duplicate. These write no row:

- a missing file, a permission error or an unsupported file type;
- a CSV or Excel file refused for the row limit or the size limit;
- a readable CSV or Excel file that failed because of a caller's option
  (`--sheet`, `--delimiter`, `--encoding`, `--date-format` or `--format`). When
  a read with any of these fails, MoneyBin reads the file again without them: if
  that yields rows, or stops at a limit, no row is written; if it fails too, the
  file is unreadable and gets its row;
- a PDF whose import stopped on a database error before it loaded;
- a duplicate; and
- a file waiting for an answer, such as a confirmation or an OFX institution
  name.

A PDF statement MoneyBin offers to an AI app logs its `needs_help` row before it
asks, one per attempt. The saved diagnosis lets someone build a report later
without re-reading the file, but without masked shapes, which are not saved. `rows_imported` counts transactions for `imported`
and table rows for `kept_as_tables`; the result's `row_kind` (`transactions` or
`table_rows`) says which.

## CLI interface

`moneybin import files` and `moneybin import inbox` print the outcome, reason
and choices. Illustrative output:

```text
statement.pdf: needs help
  Reason: 1 of 57 rows could not be placed (page 3, line 12: extra column).
  Nothing was imported.

  1. Download a CSV or OFX file from your institution, then import it.
  2. Use AI help (sends this statement to your AI app after you agree):
       moneybin import preview statement.pdf
  3. Report the problem (you review the text first):
       moneybin import diagnose statement.pdf --report
```

JSON carries the same on the file's row, as `diagnosis` and `choices`, and omits
both for a file that does not need help. An entry in the diagnosis's `rows` has
a `cause`, with `page` and `line` for a PDF or `row` for CSV and Excel. A choice
has a `kind` (`unlock`, `download`, `ai_help` or `leave`), a `text` and a
`command`, which is null for `leave`. A file retried after a confirmed layout
carries both on its `retried_files` entry.

An inbox drain carries both on each `failed` entry that needs help and in that file's `.error.yml` sidecar. A failed entry's `message` is the diagnosis, a fixed sentence for its `error_code`, or the error's class name. It is never an exception's own message, which can quote the file.

The same holds for `import files`, `import preview`, `import confirm`, the MCP import tools and the error of a refresh step. Their error text is one of:

- a message MoneyBin wrote, which holds no text from the file;
- the diagnosis, or "The import failed (ClassName)." where there is none;
- "<Step> failed — the cause is in the local log" for a refresh step.

A parser's or library's own message is never repeated. In code, `AuthoredValueError` marks the messages that are safe, and every other `ValueError`, `LookupError` or bare `OSError` is reworded by `classify_file_error`.

A confirmation still shows the file's column names and sample rows, as the proposal to decide on. A column-mapping refusal names only the columns the caller sent.

One new command:

```bash
moneybin import diagnose <path>            # reason and row details; writes nothing
moneybin import diagnose <path> --report   # report text and a pre-filled issue link

# Without an assistant: what looks wrong, and where (page:line, or a data row)
moneybin import diagnose <path> --report --looks-wrong wrong_sign --line 3:12
```

`needs_help` and `unsupported` exit non-zero. A batch continues past them and
summarizes the outcomes at the end.

A sign question for one PDF states how many other files in `pending/` the answer
also retries and, when any do, how many print the same institution and last
four. That count is an upper bound: a counted file can still ask or fail. The
sidecar records only the last four, so a file printing a longer number or
another account name is counted too.

The receipt then has one `Retried` row per file and a `Still waiting` count when
the run stopped early. A row for a file bound under the approval names its
account. JSON carries the same as `data.retried_files`, with the account in
`bound_account` (`account_id`, `account_name`), and `data.files_still_waiting`.
It omits both when no file was waiting. Retried files do not change the exit status, which describes the
named file and the refresh.

## MCP interface

No new tool. `import_files`, `import_preview`, `import_confirm` and
`import_inbox_sync` return `outcome`, and for a file that needs help the
content-free `diagnosis` and the ordered `choices`. Both have the CLI's shape,
except that a choice names the tool call that does it in `call`, and fills
`command` only when no tool can. They sit beside `outcome`: on the file's
`files[]` entry, on the inbox drain's `failed[]` entry, in `data`, or in `error.details` when the call is refused. One
line in `actions[]`, or in `error.hint`, tells the agent to show them to the
person and not to pick. The request for consent to AI help states each file's
reason, and the diagnosis stays on the result after consent.

`import_preview` returns the report text for a file that needs help, and accepts
`suspected_cause` for it. For a file that loads or is already imported, it
returns the report when given `looks_wrong`, with optional transaction ids, or a
date and amount for a missing row. The agent fills these in from what the person
said. Multi-file responses group files by question and state
how many files are waiting on it.

`import_confirm` and single-path `import_files` return `retried_files` and
`files_still_waiting` (requirement 9), with `bound_account` on each file bound
under the approval. The sign approval states how many files
in `pending/` it also covers, same-card files waiting on the account question
included. It names up to ten and, when any do, states how many
print the same institution and last four. The approval is bound to those files
and that count, so a change to either before the import refuses the approval and
the person is asked again. No retry starts more than 60 seconds into the call,
not counting the wait for the person's answer, so the refresh fits the tool time
limit. The rest are returned as `waiting`.

## Security and privacy

- Nothing leaves the machine before consent. `import diagnose` makes no network
  request; opening the issue link is the person's own action.
- AI help still discloses names, transactions and balances to the AI host. Only
  the account numbers, routing numbers and Social Security numbers MoneyBin
  identified are redacted. The choice says so.
- A report is safe because of how it is built, not because it was scrubbed.
  Every field is a number, or a value from a list in the MoneyBin source.
- Layouts returned by an AI keep the existing pattern-length and timeout limits.

## Delivery

Each step ships on its own. Steps 1, 2, 3 and 5 are for Public Beta, because
beta testers bring the files MoneyBin has not seen. Steps 4 and 6 follow in Early
Access.

1. **No junk.** Requirements 1 to 3. Statements stop being seeded everywhere.
   Delivered on `import files`, `preview`, `confirm` and `inbox`.
2. **Reasons and choices.** Requirements 7 and 12 to 16. Delivered on
   `import files`, `import diagnose`, on `import confirm` for a rejected AI
   layout, on MCP `import_files`, `import_preview` and `import_confirm`, and on
   inbox drains and their error sidecars.
3. **One question per layout.** Requirements 8 to 11.
4. **More local strategies.** Requirements 4 to 6.
5. **Problem reports.** Requirements 17 to 21, 25 and 26.
6. **Statements without balances.** Requirements 22 and 23.

Requirement 24 applies to each step as it lands.

## Testing strategy

- **Layout corpus.** Every fixed layout becomes a synthetic statement with known
  rows. CI reads the whole corpus and compares rows, not only totals.
- **No-junk test.** For each routing reason except `no_transaction_table`, every
  surface writes 0 rows to `raw.pdf_seeds`.
- **Near misses.** One split row, one old date, and one line missing from an
  otherwise valid statement. Each loads correctly or names the exact line.
- **Ambiguity.** Two readings that both reconcile with different rows load
  nothing.
- **Retry.** Confirming 1 of 35 statements of one card loads the other 34 into
  one account. A sibling with a different question stays in `pending/`, including
  one that could belong to a second account.
- **Report canaries.** Plant a distinctive name, amount, date, file name and
  account number in each file type, then assert that none appears in a report,
  MCP result, log or sidecar. Include a merchant named "New Balance", and two
  amounts of different sizes that must mask to the same shape.
- **Loaded but wrong.** A report on an imported file loads nothing and changes no
  row. Naming a transaction id, or a missing row's date and amount, finds the
  right line, and neither value appears in the report. A statement whose balance sign cannot be read imports, names the skipped
  balance and offers the report on every surface.
- **Agent limits.** An agent cannot accept an unchecked statement, start AI help
  from a drain, or add free text to a report.

## Observability

This feature has no counters of its own. The counters that recorded help
reasons, AI help and files loaded per answer were removed because nobody read
them. A new one must name the question it answers; see
[`observability.md`](observability.md).

## Dependencies

- The unattended-drain change that sends unreadable statements to `failed/`, the
  split-row and date-limit fixes, and the balanced sign preview.
- A public issue template whose fields match requirement 17.
- No new packages.

## Out of scope

- Reading scans locally. A scan needs AI that can read images.
- Running a local model. This spec only reserves its place among the choices.
- AI help for formats other than PDF.
- Automatic reporting or telemetry.
- Cleaning up seeds from earlier imports; `moneybin import revert` removes them.

## Decisions (settled 2026-12-20)

1. **A person may accept a statement MoneyBin cannot check.** Requirement 23
   relaxes the rule that every PDF transaction load reconciles. Refusing these
   statements would leave them with no PDF route at all. The limits are in the
   requirement: a person accepts, never an agent; the rows stay marked as not
   validated; and the layout is not saved.
2. **Confirming a layout loads its waiting files at once.** Requirement 9 retries
   matching files in `pending/` as part of the confirmation. A separate command
   would be easier to predict but would add a step. The question states how many
   files the answer covers, so the person sees the effect before agreeing. The
   same approval puts waiting statements that print the same institution and last
   four into the same account, including those that wait only on the account
   question.
3. **A text PDF with no tables is judged by whether it looks like a statement.**
   With card disclosures or a transaction header it is `needs_help`, so the
   person gets the reason and the choices. Without either, or without a text
   layer, it is `unsupported`: there is nothing to keep as tables.
