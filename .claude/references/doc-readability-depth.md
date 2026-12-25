# Public-doc readability — depth

Companion to [`.claude/rules/doc-readability.md`](../rules/doc-readability.md).
Read it when restructuring a page, choosing a Markdown feature, or diagnosing
why a page reads as a wall of text.

## In-repo exemplars

Copy the shape of these before inventing one.

| Page or fragment | What it does |
|---|---|
| `README.md` | Runnable demo, real output, then links; longest paragraph 44 words |
| `docs/README.md` | Routes by reader and task |
| `docs/guides/choosing-a-bank-connection.md` | Decision table, bold lead-ins, numbered completeness check |
| `docs/guides/scenario-authoring.md` | Recipe first, numbered steps |
| `docs/guides/what-the-ai-sees.md` (opening) | One-sentence answer, diagram, table |
| `docs/audience.md` | One repeated template per persona |
| `docs/reference/data-model.md` → "Which view should I use?" | Question-shaped lookup table |
| `docs/guides/reports.md` → question-per-report table | Maps a reader question to a report |

## Page skeletons

**README**

1. `# Name` and a one-sentence description
2. What it does and who it is for
3. One real transcript
4. Install
5. First result (3–5 commands with output)
6. What works today
7. Documentation, linked by reader goal
8. Help, contributing, license

**How-to guide**

1. `# Do the task` (base verb)
2. Outcome in 1–2 sentences
3. `## Before you begin`
4. `## Steps` (numbered; intent, command, result)
5. `## Check the result`
6. `## If something goes wrong` (headings are the error strings)
7. `## Next steps` (1–3 links, including the reference page)

**Reference page**

1. `# Noun phrase`
2. Scope in one sentence
3. Summary table linking to entries
4. One `##` per entry, in product order
5. The same fields in the same order for every entry
6. Minimal example
7. `## Related`

**Explanation / architecture**

1. `# Subject`
2. The question answered, and the answer
3. Mermaid diagram of the whole
4. `## Main parts`
5. `## Why it works this way`
6. `## Limits`
7. `## Go deeper`

## The nine density patterns

Names for what an audit of 39 pages found (2026-12). Use them in review
comments and briefs.

| Pattern | Looks like | Fix |
|---|---|---|
| Paragraph after the transcript | A command, its output, then one block mixing column meanings, edge cases, and internals | Intent sentence before the command; one line on what to notice after; the rest to reference |
| Paragraph bullets | List items of 40+ words carrying exceptions | Lead-in term plus one sentence; exceptions become sub-items or move |
| Provenance before content | How a transcript was captured, told in the page opening | Footer section |
| Restated caveat | The same rule in full on several pages | One home; one-line version and a link elsewhere |
| Prose command catalog | Commands and flags described in sentences | Link the generated reference; keep only the task's flags |
| Cell as document | A table cell of 25+ words | Give the row its own section, or split columns |
| Rationale inside the rule | The design argument where the reader needs "use X" | Rule first; rationale after or on the explanation page |
| Four-fact sentence | Em dashes and semicolons chaining conditions | One fact per sentence; conditions first |
| Limitation told twice | A closing "not built yet" list repeating the body | Keep the limit beside its feature; delete the recap |

## GitHub Markdown features

Rendering verified on github.com 2026-12-22. "Site risk" is the cost when the
docs move to a static site (Python-Markdown dialect).

| Feature | Use for | Keep out of | Site risk |
|---|---|---|---|
| Alerts `> [!WARNING]` | Data loss, security, irreversible steps | Emphasis and asides; lists and `<details>` (renders as a plain quote there) | Medium: needs a callout extension |
| `<details>` | Long transcripts, rare platform variants | Prerequisites, warnings, required steps | High: inner Markdown renders raw without extra attributes |
| Outline menu (automatic) | Default in-page navigation | n/a | Low |
| Hand-written contents list | Index pages only | Ordinary pages | Drifts as headings change |
| Mermaid | Flows, sequences, states | Anything a list says; wide graphs shrink to ~309 px on a phone | Low |
| Tables | Short comparable values | Prose, long commands; wide tables scroll sideways on a phone | Low |
| Task lists | Contributor checklists | Roadmap status, guide steps | Low |
| Footnotes | Citations | Caveats the reader needs | Low |
| Heading anchors | Deep links | Headings with punctuation (anchor slugs differ between renderers) | Medium |
| Relative links | All in-repo links | n/a | Medium for links leaving `docs/` |
| Language-tagged code blocks | Every block; lowercase tag | n/a | Low |
| `<kbd>` | Real keystrokes | Commands, UI labels | Low |

Write lists with a blank line before them and 4-space nesting: GitHub tolerates
less, the site renderer folds the list into the paragraph.

The rendered text column is about 130 characters wide on a desktop, so a long
paragraph reads worse on github.com than in an editor. Keep code lines near 60
characters where the command allows.

## Sources

Thresholds are the convergence of these; each was read 2026-12-22.

- Paragraph and sentence limits: GOV.UK content guidance (5 sentences, 25
  words); Google developer documentation style guide (review over 5–6
  sentences, under 26 words); Microsoft Writing Style Guide (3–7 lines, one
  line per table cell).
- Scanning, answer-first, plain language for experts: Nielsen Norman Group
  (inverted pyramid, layer-cake scanning, plain language for experts).
- One job per page: Diátaxis.
- Procedures, prerequisites, alert limits: GitHub Docs style guide and content
  model; The Good Docs Project how-to template.
- Procedure unit, limits beside features, bounded security claims: observed in
  the uv, ripgrep, age, restic, Litestream, Datasette, and Stripe docs.

House departures from those sources: imperative mood over "you"; no
conversational warmth; status emoji allowed in tables when paired with a word.
