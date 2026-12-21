"""Regression checks for public documentation policy.

Guards four documentation and agent-routing rules:

1. Specs and ADRs explain MoneyBin decisions with the project's own
   constraints and evidence, not an external product's behavior. The lexicon
   scan below is a backstop for the manual audit, not the enforcement
   mechanism: it matches paragraph-joined text so a phrase split across a
   markdown line wrap cannot hide, but synonyms outside the lexicon still
   require reviewer judgment.
2. Public documents never link into ``private/``.
3. Active agent instructions never route work to retired local trackers or the
   retired ``update-specs`` skill.
4. Every public statement of a count listed in ``_stated_figures`` equals the
   value the code derives.

A paragraph that must legitimately name an external product (a compatibility
matrix, a migration note) declares it inline with
``<!-- external-products-ok: <reason> -->`` in that paragraph; undeclared
matches fail.
"""

from __future__ import annotations

import json
import re
import shlex
import shutil
import subprocess  # noqa: S404 -- the policy test queries local Git metadata
from collections.abc import Iterator
from pathlib import Path
from typing import NamedTuple

import pytest
from typer._click import Command
from typer._coercion import resolve_type_descriptor
from typer.core import TyperArgument, TyperCommand, TyperGroup, TyperOption
from typer.models import ArgumentInfo, OptionInfo

_REPO_ROOT = Path(__file__).resolve().parents[1]


def _unreleased_category_problems(text: str) -> list[str]:
    allowed = {"Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"}
    seen: set[str] = set()
    problems: list[str] = []
    in_unreleased = False
    for line in text.splitlines():
        if line.startswith("## "):
            in_unreleased = line.strip() == "## [Unreleased]"
        elif in_unreleased and line.startswith("### "):
            category = line.removeprefix("### ").strip()
            if category not in allowed:
                problems.append(f"Unknown category: {category}")
            elif category in seen:
                problems.append(f"Duplicate category: {category}")
            seen.add(category)
    return problems


@pytest.mark.parametrize(
    "heading", ["Added", "Changed", "Deprecated", "Removed", "Fixed", "Security"]
)
def test_unreleased_rejects_duplicate_categories(heading: str) -> None:
    text = f"## [Unreleased]\n### {heading}\n- First\n### {heading}\n- Second\n"
    assert _unreleased_category_problems(text) == [f"Duplicate category: {heading}"]


def test_unreleased_rejects_unknown_categories() -> None:
    assert _unreleased_category_problems("## [Unreleased]\n### Fixes\n") == [
        "Unknown category: Fixes"
    ]


def test_unreleased_ignores_released_history() -> None:
    text = "## [Unreleased]\n### Fixed\n## [M1]\n### Fixed\n### Fixed\n### Other\n"
    assert _unreleased_category_problems(text) == []


def test_unreleased_changelog_categories() -> None:
    problems = _unreleased_category_problems((_REPO_ROOT / "CHANGELOG.md").read_text())
    assert not problems, "CHANGELOG.md [Unreleased]: " + "; ".join(problems)


def _git_executable() -> str:
    executable = shutil.which("git")
    if executable is None:
        raise RuntimeError("documentation policy check requires Git")
    return executable


_GIT = _git_executable()
_AUTHORITY_DOCS = (_REPO_ROOT / "docs" / "specs", _REPO_ROOT / "docs" / "decisions")
_PUBLIC_DOC_FILES = (
    _REPO_ROOT / "README.md",
    _REPO_ROOT / "CONTRIBUTING.md",
    _REPO_ROOT / "CONTEXT.md",
    _REPO_ROOT / "CHANGELOG.md",
    _REPO_ROOT / "SECURITY.md",
)
_PUBLIC_DOC_ROOT = _REPO_ROOT / "docs"
_ALLOW_MARKER = "external-products-ok"
_RETIRED_ROUTE_DESCRIPTION_MARKER = "retired-route-description-ok"
_AUTHORIZED_PRIVATE_REPOSITORY_ROUTE = re.compile(
    r"(?<![\w./-])(?:https://github\.com/)?bsaffel/moneybin-private/"
)
_COMPETITOR_DERIVATION = re.compile(
    r"\b(?:"
    r"competitor(?:s|'s|’s)?|"
    r"competitive(?:\s+(?:bar|context|landscape))?|"
    r"adopted\s+(?:verbatim\s+)?from|"
    r"inspired\s+by|"
    r"learned\s+from|"
    r"model(?:l)?ed\s+on|"
    r"best-in-class|"
    r"(?:cross-project|cross-aggregator)\s+survey"
    r")\b",
    re.IGNORECASE,
)
# Inline links, reference-style definitions, and HTML hrefs — all three
# Markdown link destinations a public doc could use to reach private/.
_PRIVATE_LINK = re.compile(
    r"\]\(/?(?:\.{1,2}/)*private/"
    r"|^\s*\[[^\]]+\]:\s*/?(?:\.{1,2}/)*private/"
    r"|href=[\"']/?(?:\.{1,2}/)*private/"
)
_RETIRED_AGENT_ROUTE = re.compile(
    r"private/"
    r"|`private`"
    r"|\bprivate\s+(?:directory|folder|tracker|tree)\b"
    r"|docs/followups\.md"
    r"|update-(?:progress|specs)\b"
)


def _authority_documents() -> list[Path]:
    return sorted(
        document
        for root in _AUTHORITY_DOCS
        for document in root.rglob("*.md")
        if "archived" not in document.parts
    )


def _active_agent_instruction_files(repo_root: Path = _REPO_ROOT) -> list[Path]:
    tracked = subprocess.run(  # noqa: S603 -- fixed Git binary and arguments
        [_GIT, "ls-files", "-z"],
        cwd=repo_root,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.split("\0")
    files: list[Path] = []
    for raw_path in tracked:
        if not raw_path:
            continue
        relative = Path(raw_path)
        posix = relative.as_posix()
        if (
            relative.name in {"AGENTS.md", "CLAUDE.md", "CONTEXT.md"}
            or (posix.startswith(".claude/") and relative.suffix == ".md")
            or posix
            in {
                ".github/ai-review-protocol.md",
                ".github/workflows/ai-review.yml",
            }
            or relative.name.endswith(".prompt.md")
        ):
            files.append(repo_root / relative)
    return sorted(files)


def _has_retired_agent_route(line: str) -> bool:
    without_authorized_repository = _AUTHORIZED_PRIVATE_REPOSITORY_ROUTE.sub("", line)
    return bool(_RETIRED_AGENT_ROUTE.search(without_authorized_repository))


def test_retired_route_guard_covers_any_local_private_destination() -> None:
    """The blanket local-private ban is not limited to historical folder names."""
    assert _has_retired_agent_route("save durable evidence in private/")
    assert _has_retired_agent_route("save durable evidence in `private/`")
    assert _has_retired_agent_route("save the plan in `private`")
    assert _has_retired_agent_route("save the plan in the private directory")
    assert _has_retired_agent_route("save durable evidence in private/evidence/")
    assert _has_retired_agent_route("save durable evidence in ./moneybin-private/")
    assert _has_retired_agent_route("save durable evidence in evil-moneybin-private/")
    assert _has_retired_agent_route(
        "save evidence in https://evil.example/bsaffel/moneybin-private/"
    )
    assert not _has_retired_agent_route(
        "save durable evidence in bsaffel/moneybin-private/evidence/"
    )
    assert not _has_retired_agent_route(
        "save evidence in https://github.com/bsaffel/moneybin-private/evidence/"
    )
    assert not _has_retired_agent_route("keep private strategy in the canonical repo")


def test_retired_route_guard_covers_unslashed_skill_names() -> None:
    assert _has_retired_agent_route("the update-specs skill helps here")
    assert _has_retired_agent_route("route work to update-progress")


def test_active_agent_instruction_files_include_all_harness_surfaces() -> None:
    """Every repository agent-instruction surface participates in the guard."""
    expected = {
        _REPO_ROOT / "AGENTS.md",
        _REPO_ROOT / "CLAUDE.md",
        _REPO_ROOT / "CONTEXT.md",
        _REPO_ROOT / "design-system/CLAUDE.md",
    }
    for root in (
        _REPO_ROOT / ".claude" / "commands",
        _REPO_ROOT / ".claude" / "references",
        _REPO_ROOT / ".claude" / "rules",
        _REPO_ROOT / ".claude" / "skills",
    ):
        expected.update(root.rglob("*.md"))
    expected.update((_REPO_ROOT / "design-system" / "components").rglob("*.prompt.md"))
    expected.add(_REPO_ROOT / ".github" / "ai-review-protocol.md")
    expected.add(_REPO_ROOT / ".github" / "workflows" / "ai-review.yml")
    assert expected == set(_active_agent_instruction_files())


def test_active_agent_instruction_files_ignore_untracked_nested_checkout(
    tmp_path: Path,
) -> None:
    """Ignored worktrees do not contribute stale instructions to this checkout."""
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(  # noqa: S603 -- isolated test repository
        [_GIT, "init", "-q"], cwd=repo, check=True
    )
    tracked = repo / "CLAUDE.md"
    tracked.write_text("current\n")
    stale = repo / ".worktrees" / "stale" / "CLAUDE.md"
    stale.parent.mkdir(parents=True)
    stale.write_text("save work in private/\n")
    subprocess.run(  # noqa: S603 -- isolated test repository
        [_GIT, "add", "CLAUDE.md"], cwd=repo, check=True
    )

    assert _active_agent_instruction_files(repo) == [tracked]


def _paragraphs(text: str) -> list[tuple[int, str]]:
    """Split into (first_line_number, space-joined-text) paragraphs.

    Joining wrapped lines is the point: a trigger phrase split across a
    markdown line wrap must still match.
    """
    paragraphs: list[tuple[int, str]] = []
    current: list[str] = []
    start_line = 1
    for line_number, line in enumerate(text.splitlines(), start=1):
        if line.strip():
            if not current:
                start_line = line_number
            current.append(line.strip())
        elif current:
            paragraphs.append((start_line, " ".join(current)))
            current = []
    if current:
        paragraphs.append((start_line, " ".join(current)))
    return paragraphs


def test_public_design_authority_is_not_competitor_derived() -> None:
    """Specs and ADRs name MoneyBin's constraints, not a competitor's behavior."""
    documents = _authority_documents()
    assert documents, "documentation policy check found no authority documents"

    violations: list[str] = []
    for document in documents:
        for start_line, paragraph in _paragraphs(document.read_text()):
            if _ALLOW_MARKER in paragraph:
                continue
            if match := _COMPETITOR_DERIVATION.search(paragraph):
                path = document.relative_to(_REPO_ROOT)
                violations.append(f"{path}:{start_line}: {match.group()!r}")

    assert not violations, (
        "Public specs and ADRs must state MoneyBin's own rationale. Keep "
        "comparative research private, or declare a legitimate external-product "
        f"mention inline with `<!-- {_ALLOW_MARKER}: <reason> -->`; see "
        ".claude/rules/documentation.md.\n" + "\n".join(violations)
    )


def test_public_docs_do_not_link_private() -> None:
    """Public documents never link into private/ (rule: Visibility)."""
    documents = [f for f in _PUBLIC_DOC_FILES if f.exists()]
    documents += sorted(_PUBLIC_DOC_ROOT.rglob("*.md"))
    assert documents, "documentation policy check found no public documents"

    violations: list[str] = []
    for document in documents:
        for line_number, line in enumerate(document.read_text().splitlines(), start=1):
            if _PRIVATE_LINK.search(line):
                path = document.relative_to(_REPO_ROOT)
                violations.append(f"{path}:{line_number}: {line.strip()[:120]}")

    assert not violations, (
        "Public documents must not link into private/. Replace the reference "
        "with a public issue, roadmap item, or an honest statement that the "
        "work is planned; see .claude/rules/documentation.md.\n" + "\n".join(violations)
    )


def test_active_agent_instructions_do_not_route_to_retired_trackers_or_skills() -> None:
    """Active instructions use GitHub, Linear, and session scratch surfaces."""
    documents = _active_agent_instruction_files()
    assert documents, "agent routing policy check found no active instructions"

    violations: list[str] = []
    for document in documents:
        for line_number, line in enumerate(document.read_text().splitlines(), start=1):
            if (
                _RETIRED_ROUTE_DESCRIPTION_MARKER not in line
                and _has_retired_agent_route(line)
            ):
                path = document.relative_to(_REPO_ROOT)
                violations.append(f"{path}:{line_number}: {line.strip()[:120]}")

    retired_skill = _REPO_ROOT / ".claude" / "skills" / "update-specs" / "SKILL.md"
    if retired_skill.exists():
        violations.append(
            f"{retired_skill.relative_to(_REPO_ROOT)}: retired skill exists"
        )

    assert not violations, (
        "Active agent instructions must route private knowledge to "
        "bsaffel/moneybin-private, coordination to Linear, public delivery to "
        "GitHub, and disposable plans to session scratch. Remove retired local "
        "tracker and update-specs routes. Descriptive mentions of the retired "
        "path must declare `<!-- retired-route-description-ok -->`.\n"
        + "\n".join(violations)
    )


def test_project_tracking_locator_routes_to_canonical_private_declaration() -> None:
    declaration = json.loads(
        (_REPO_ROOT / ".agents/project-tracking.json").read_text(encoding="utf-8")
    )

    assert declaration == {
        "schema_version": 1,
        "project_id": "moneybin",
        "declaration_mode": "locator",
        "delivery_repository": "bsaffel/moneybin",
        "canonical_repository": "bsaffel/moneybin-private",
    }


# ---------------------------------------------------------------------------
# CLI invocations in public docs resolve to registered commands
# ---------------------------------------------------------------------------

# The user-facing set only: specs and ADRs describe planned or superseded
# commands by design, and CHANGELOG entries are historical.
_USER_FACING_DOC_DIRS = ("guides", "reference")
_CLI_INVOCATION_MARKER = "cli-invocation-ok"
_FENCE = re.compile(r"^(?P<fence>`{3,}|~{3,})\s*(?P<lang>[\w-]*)")
# Fenced blocks in these languages show shell input; every other language
# (mermaid, yaml, sql, python, …) mentions `moneybin` as data, not as a command.
_SHELL_LANGS = {"", "bash", "sh", "shell", "zsh", "console", "shell-session", "text"}
# A span may soft-wrap; a blank line ends the paragraph and with it the span.
_INLINE_CODE = re.compile(r"`((?:[^`\n]|\n(?!\n))+)`")
_INVOCATION_START = re.compile(r"(?<![\w./:@-])moneybin(?=\s+[A-Za-z<*{-])")
_TERMINATORS = {"|", "||", "&&", ";", ">", ">>", "2>", "<"}
# `2>&1`, `>/dev/null`, a trailing `&`. Not `<`: that opens a placeholder.
_REDIRECTION = re.compile(r"^(\d*>|&>|&$)")
_ELISIONS = {"...", "…"}
_COMMAND_SUBSTITUTION = re.compile(r"\$\((?P<inner>[^()]*)\)")
_SUBSTITUTED_INVOCATION = re.compile(r"^\s*moneybin(?:\s|$)")
_ANGLE_PLACEHOLDER = re.compile(r"<[^<>]*>")
_OPTIONAL_SEGMENT = re.compile(r"\[([^\[\]]*)\]")
_TRAILING_COMMENT = re.compile(r"(^|\s)#.*$")
_BRACE_ALTERNATIVES = re.compile(r"^\{([^{}]+)\}$")
_PATH_LIKE = re.compile(r"^[~./]|\.\w+$")


class _CodeLine(NamedTuple):
    """One scanned line and where it came from.

    A fenced shell block is a transcript that must run as written
    (``runnable=True``); an inline span or table row names a command
    (``runnable=False``) and is held to a looser standard.
    """

    number: int
    code: str
    runnable: bool


def _user_facing_documents() -> list[Path]:
    documents = [
        _REPO_ROOT / "README.md",
        _REPO_ROOT / "CONTRIBUTING.md",
        _REPO_ROOT / "CONTEXT.md",
    ]
    documents += sorted(_PUBLIC_DOC_ROOT.glob("*.md"))
    for directory in _USER_FACING_DOC_DIRS:
        documents += sorted((_PUBLIC_DOC_ROOT / directory).rglob("*.md"))
    return [document for document in documents if document.exists()]


def _inline_spans(prose: list[tuple[int, str]]) -> list[tuple[int, str]]:
    """Inline code spans in one run of prose, each on the line it opens."""
    if not prose:
        return []
    first, joined = prose[0][0], "\n".join(line for _, line in prose)
    spans: list[tuple[int, str]] = []
    for match in _INLINE_CODE.finditer(joined):
        number = first + joined.count("\n", 0, match.start())
        span = " ".join(match.group(1).split())
        spans.append((number, span))
    return spans


def _fence_state(text: str) -> Iterator[tuple[str, re.Match[str] | None, bool, bool]]:
    """Yield `(line, marker, inside, opening)` for every line of a document.

    `marker` is the fence match on a line that opens or closes a block, and
    `opening` says which; `inside` is true for the lines between them. A marker
    may be indented under a list item, and a longer marker closes a block only
    if it starts with the one that opened it. Every fence-aware scan in this
    module reads this one state machine so none can drift from the others.
    """
    fence: str | None = None
    for line in text.splitlines():
        match = _FENCE.match(line.strip())
        if match and (fence is None or line.strip().startswith(fence)):
            opening = fence is None
            fence = match.group("fence") if opening else None
            yield line, match, False, opening
        else:
            yield line, None, fence is not None, False


def _code_lines(text: str) -> list[_CodeLine]:
    """Return one `_CodeLine` per fenced-block line and inline code span."""
    lines: list[_CodeLine] = []
    prose: list[tuple[int, str]] = []
    shell_block = False
    for number, (line, marker, inside, opening) in enumerate(
        _fence_state(text), start=1
    ):
        if marker:
            lines += (_CodeLine(n, c, runnable=False) for n, c in _inline_spans(prose))
            prose = []
            if opening:
                shell_block = marker.group("lang").lower() in _SHELL_LANGS
            continue
        if inside:
            if shell_block:
                lines.append(_CodeLine(number, line, runnable=True))
        else:
            prose.append((number, line))
    lines += (_CodeLine(n, c, runnable=False) for n, c in _inline_spans(prose))
    return lines


def _join_continuations(lines: list[_CodeLine]) -> list[_CodeLine]:
    joined: list[_CodeLine] = []
    for entry in lines:
        if joined and joined[-1].code.rstrip().endswith("\\"):
            previous = joined[-1]
            joined[-1] = _CodeLine(
                previous.number,
                previous.code.rstrip()[:-1] + " " + entry.code.strip(),
                previous.runnable,
            )
        else:
            joined.append(entry)
    return joined


def _unmask_or_hide_substitution(match: re.Match[str]) -> str:
    """Unwrap `$(moneybin …)` so its invocation is checked.

    Any other substitution (`$(date +%F)`) stays an opaque `SUBST` so it
    can't split an outer invocation's arguments apart.
    """
    inner = match.group("inner")
    if _SUBSTITUTED_INVOCATION.match(inner):
        return f" {inner.strip()} ; "
    return "SUBST"


def _optional_segment(match: re.Match[str]) -> str:
    """`[--yes]` keeps its option; any other bracket is an optional positional.

    Click's own usage line (`moneybin profile create [OPTIONS] NAME`, as the
    generated reference prints it) spells its options as `[OPTIONS]`, which
    names no positional at all.
    """
    inner = match.group(1)
    if inner.startswith("-"):
        return inner
    return "" if inner == "OPTIONS" else "<optional>"


def _invocations(code: str) -> list[list[str]]:
    """Every `moneybin …` token list found in one line of code."""
    code = _TRAILING_COMMENT.sub(r"\1", code)
    code = _COMMAND_SUBSTITUTION.sub(_unmask_or_hide_substitution, code)
    code = _ANGLE_PLACEHOLDER.sub(lambda m: m.group(0).replace(" ", "_"), code)
    code = _OPTIONAL_SEGMENT.sub(_optional_segment, code)
    found: list[list[str]] = []
    for match in _INVOCATION_START.finditer(code):
        rest = code[match.end() :]
        opener = code[match.start() - 1] if match.start() else ""
        if opener in {"'", '"'} and opener in rest:
            rest = rest[: rest.index(opener)]
        elif opener == "(" and ")" in rest:
            rest = rest[: rest.index(")")]
        for quote in ('"', "'"):  # a multi-line string: stop where it opens
            if rest.count(quote) % 2:
                # The cut string may have been an option's value (`--sql
                # "SELECT …`): an elision keeps that option from reading as
                # the last token in the invocation with nothing following.
                rest = rest[: rest.index(quote)] + " ..."
        try:
            tokens = shlex.split(rest, posix=True)
        except ValueError:
            tokens = rest.replace("'", "").replace('"', "").split()
        command: list[str] = []
        for token in tokens:
            if (
                token in _TERMINATORS
                or token.startswith("#")
                or _REDIRECTION.match(token)
            ):
                break
            command.append(token if token in _ELISIONS else token.rstrip(";,.)"))
            if token.endswith(";"):  # `db lock; moneybin db unlock`
                break
        found.append(command)
    return found


def _is_placeholder(token: str) -> bool:
    return (
        token.startswith(("<", "…", "...", "*"))
        or token in {"ARGS", "COMMAND", "SUBCOMMAND", "SUBST"}
        or (token.isupper() and len(token) > 1)
    )


def _names_a_command_slot(placeholder: str) -> bool:
    return any(word in placeholder.lower() for word in ("command", "group", "verb"))


def _expand_alternatives(token: str) -> list[str]:
    brace = _BRACE_ALTERNATIVES.match(token)
    if brace:
        return [part.strip() for part in brace.group(1).split(",")]
    if "|" in token:
        return token.split("|")
    if "/" in token and not _PATH_LIKE.search(token):
        return token.split("/")
    return [token]


def _resolve_invocation(
    tokens: list[str], root: Command, *, runnable: bool
) -> str | None:
    """Return why the invocation does not resolve, or None when it does.

    A runnable invocation (from a fenced shell block — a transcript that must
    run as written) is held to four additional checks a mention (an inline
    span or table row naming a command) is not: a group requiring a
    subcommand must get one, a value-taking option must get a value (and gets
    the very next token regardless of its shape, matching Click's own greedy
    consumption), a required positional argument must actually be present
    (a required variadic counts as needing one), and every required option
    must be seen.
    """
    node = root
    path = ["moneybin"]
    parents: list[tuple[Command, list[str]]] = []
    positionals = 0
    options_done = False
    saw_help = False
    seen_options: set[TyperOption] = set()
    index = 0
    while index < len(tokens):
        token = tokens[index]
        index += 1
        if token in {"--help", ""}:  # CLI argument, not a secret
            saw_help = saw_help or token == "--help"  # noqa: S105  # ditto
            continue
        if token == "--":  # noqa: S105  # end of options: the rest are positionals
            options_done = True
            continue
        if token == "/":  # noqa: S105  # `db init / lock / unlock`: leaf siblings
            if parents:
                node, path = parents.pop()
                positionals = 0
                seen_options = set()
            continue
        if token in {"*", "…", "..."}:  # CLI argument, not a secret
            return None  # a wildcard or elision: nothing checkable past it
        if (
            token.startswith("-")
            and len(token) > 1
            and not token[1].isdigit()  # `-12.50` is a value, not an option
            and not options_done
        ):
            name, has_inline_value = token.split("=", 1)[0], "=" in token
            aliases = name.split("/")  # `--refresh/--no-refresh`: each must exist
            if any("<" in alias for alias in aliases):
                continue  # `--clear-<field>`: a placeholder for an option family
            options = [p for p in node.params if isinstance(p, TyperOption)]
            declared = {
                alias for p in options for alias in (*p.opts, *p.secondary_opts)
            }
            unknown = [alias for alias in aliases if alias not in declared]
            if unknown:
                return f"`{' '.join(path)}` does not accept option `{unknown[0]}`"
            option = next(
                p for p in options if aliases[0] in (*p.opts, *p.secondary_opts)
            )
            seen_options.add(option)
            if (
                runnable
                and not option.is_flag
                and not has_inline_value
                and index >= len(tokens)
            ):
                return f"`{' '.join(path)}` option `{name}` requires a value"
            following = tokens[index] if index < len(tokens) else ""
            # A bare value-taking option in an inline mention (`--pattern`,
            # `--match-type {exact,contains,regex}`) must not swallow the next
            # flag; a negative number (`--amount -12.50`) is still a value. A
            # *runnable* transcript gets no such benefit of the doubt: Click
            # itself always consumes the very next token as the value,
            # whatever it looks like.
            looks_like_option = (
                following.startswith("-") and not following[1:2].isdigit()
            )
            takes_next_token = following != "" and (runnable or not looks_like_option)
            if not option.is_flag and not has_inline_value and takes_next_token:
                index += 1  # the option's value
            continue
        if _is_placeholder(token):
            if isinstance(node, TyperGroup):
                if node is root or _names_a_command_slot(token):
                    return None  # `moneybin <command>`: nothing checkable
                return f"`{' '.join(path)}` takes a subcommand, not `{token}`"
            positionals += 1
        elif isinstance(node, TyperGroup):
            alternatives = _expand_alternatives(token)
            unknown = [alt for alt in alternatives if alt not in node.commands]
            if unknown:
                return f"`{' '.join(path)}` has no subcommand `{unknown[0]}`"
            if len(alternatives) > 1:
                return None  # `{a,b}` at a command position: each exists
            parents.append((node, list(path)))
            node = node.commands[token]
            path.append(token)
            positionals = 0
            seen_options = set()
            continue
        else:
            positionals += 1
        arguments = [p for p in node.params if isinstance(p, TyperArgument)]
        capacity = sum(
            float("inf") if argument.nargs < 0 else argument.nargs
            for argument in arguments
        )
        if positionals > capacity:
            return f"`{' '.join(path)}` takes no positional `{token}`"
    # A concrete group with no callback of its own (`invoke_without_command`
    # unset) errors when invoked bare, e.g. `db key` — only `db key show`
    # works. `moneybin <command>` at the root is a generic reference, not an
    # invocation, so root is exempt; `--help` anywhere satisfies the
    # subcommand requirement (`moneybin db --help` is valid).
    if (
        runnable
        and not saw_help
        and isinstance(node, TyperGroup)
        and node is not root
        and not getattr(node, "invoke_without_command", False)
    ):
        return f"`{' '.join(path)}` takes a subcommand"
    # A runnable invocation that stops before a required positional arrives
    # (`moneybin db key import` with no path) exits non-zero, same as the
    # subcommand and option-value checks above. A required variadic
    # (`FILE_PATHS...` `[required]`) still needs at least one.
    if runnable and not saw_help and not isinstance(node, TyperGroup):
        arguments = [p for p in node.params if isinstance(p, TyperArgument)]
        minimum = sum(
            (1 if argument.required else 0)
            if argument.nargs < 0
            else (argument.nargs if argument.required else 0)
            for argument in arguments
        )
        if positionals < minimum:
            return (
                f"`{' '.join(path)}` requires {minimum} positional argument(s), "
                f"got {positionals}"
            )
        missing_options = [
            option
            for option in node.params
            if isinstance(option, TyperOption)
            and option.required
            and option not in seen_options
        ]
        if missing_options:
            return (
                f"`{' '.join(path)}` is missing required option "
                f"`{missing_options[0].opts[0]}`"
            )
    return None


def test_public_docs_cli_invocations_resolve() -> None:
    """Every `moneybin …` in a user-facing doc names a registered command.

    Registered means the group and subcommand exist and every option is one
    the command declares; placeholders are not checked. A fenced shell block
    is a transcript that must run as written, so it is additionally held to a
    subcommand, a required option, and a required positional (including a
    required variadic) actually being present, and a value-taking option
    greedily consuming the next token exactly as Click does; an inline span
    or table row names a command and is exempt from those four. A line that
    must show a wrong invocation on purpose (an error example) carries
    ``<!-- cli-invocation-ok: <reason> -->``.
    """
    from typer.main import get_command

    from moneybin.cli.main import app

    root = get_command(app)
    assert isinstance(root, TyperGroup)
    violations: list[str] = []
    for document in _user_facing_documents():
        text = document.read_text()
        allowed_lines = {
            number
            for number, line in enumerate(text.splitlines(), start=1)
            if _CLI_INVOCATION_MARKER in line
        }
        for entry in _join_continuations(_code_lines(text)):
            if entry.number in allowed_lines:
                continue
            for tokens in _invocations(entry.code):
                problem = _resolve_invocation(tokens, root, runnable=entry.runnable)
                if problem:
                    relative = document.relative_to(_REPO_ROOT)
                    violations.append(f"{relative}:{entry.number}: {problem}")

    assert not violations, (
        "Public docs cite CLI invocations that do not resolve against the "
        "registered command tree (run `uv run moneybin <group> --help`). Fix the "
        "doc, or mark a deliberate error example with "
        "`<!-- cli-invocation-ok: reason -->`.\n" + "\n".join(violations)
    )


# ---------------------------------------------------------------------------
# CLI-invocation guard parser: unit tests against a synthetic fixture
# ---------------------------------------------------------------------------
#
# Independent of the real MoneyBin CLI and the current doc corpus: correctness
# here does not depend on the corpus happening to exercise a given code path.


def _fixture_callback() -> None:
    """Shared no-op callback: these commands are inspected, never invoked."""


def _argument(name: str, *, required: bool, nargs: int = 1) -> TyperArgument:
    return TyperArgument(
        param_decls=[name],
        type_descriptor=resolve_type_descriptor(str, ArgumentInfo()),
        required=required,
        nargs=nargs,
    )


def _option(*decls: str, is_flag: bool = False, required: bool = False) -> TyperOption:
    return TyperOption(
        param_decls=list(decls),
        type_descriptor=resolve_type_descriptor(bool if is_flag else str, OptionInfo()),
        is_flag=is_flag,
        required=required,
    )


@pytest.fixture
def _fixture_cli() -> TyperGroup:  # pyright: ignore[reportUnusedFunction]  # pytest fixture
    """A small synthetic command tree exercising the resolver's checks.

    Built from Typer's command classes directly (not its decorator sugar, and not
    nested `def`s pyright can't see used) — a fixture only ever inspected,
    never invoked.
    """
    db = TyperGroup(
        name="db",
        commands={"show": TyperCommand("show", callback=_fixture_callback)},
        # No `invoke_without_command`: a bare invocation requires a subcommand.
    )
    inbox = TyperGroup(
        name="inbox",
        commands={"list": TyperCommand("list", callback=_fixture_callback)},
        invoke_without_command=True,  # Runs its own callback bare.
        callback=_fixture_callback,
    )
    create = TyperCommand(
        "create",
        callback=_fixture_callback,
        params=[
            _argument("name", required=True),
            _argument("amount", required=False),
        ],
    )
    commit = TyperCommand(
        "commit",
        callback=_fixture_callback,
        params=[_option("-y", "--yes", is_flag=True)],
    )
    rules = TyperCommand(
        "rules",
        callback=_fixture_callback,
        params=[_option("--pattern")],
    )
    secret = TyperCommand("secret", callback=_fixture_callback, hidden=True)
    deploy = TyperCommand(
        "deploy",
        callback=_fixture_callback,
        params=[_option("--target", required=True)],
    )
    files = TyperCommand(
        "files",
        callback=_fixture_callback,
        params=[_argument("file_paths", nargs=-1, required=True)],
    )
    return TyperGroup(
        name="cli",
        commands={
            "db": db,
            "inbox": inbox,
            "create": create,
            "commit": commit,
            "rules": rules,
            "secret": secret,
            "deploy": deploy,
            "files": files,
        },
    )


@pytest.mark.parametrize(
    ("tokens", "runnable", "expected_ok"),
    [
        # Bare group requiring a subcommand: strict only when runnable.
        pytest.param(["db"], True, False, id="bare-group-runnable-violation"),
        pytest.param(["db"], False, True, id="bare-group-inline-ok"),
        # `--help` anywhere satisfies the subcommand requirement, either way.
        pytest.param(["db", "--help"], True, True, id="group-help-runnable-ok"),
        pytest.param(["db", "--help"], False, True, id="group-help-inline-ok"),
        # A group with its own callback (`invoke_without_command=True`) never
        # needs a subcommand.
        pytest.param(["inbox"], True, True, id="invoke-without-command-ok"),
        # A value-taking option at the very end: strict only when runnable.
        pytest.param(
            ["rules", "--pattern"], True, False, id="option-value-runnable-violation"
        ),
        pytest.param(["rules", "--pattern"], False, True, id="option-value-inline-ok"),
        # A missing required positional: strict only when runnable.
        pytest.param(
            ["create"], True, False, id="missing-positional-runnable-violation"
        ),
        pytest.param(["create"], False, True, id="missing-positional-inline-ok"),
        # The optional positional may be omitted either way.
        pytest.param(
            ["create", "foo"], True, True, id="optional-positional-omitted-ok"
        ),
        # A flag never needs a value, regardless of position.
        pytest.param(["commit", "-y"], True, True, id="flag-no-value-needed"),
        # Negative number is a value, not an option.
        pytest.param(
            ["create", "foo", "-12.50"], True, True, id="negative-number-is-value"
        ),
        # A missing required option: strict only when runnable.
        pytest.param(["deploy"], True, False, id="missing-required-option-runnable"),
        pytest.param(["deploy"], False, True, id="missing-required-option-inline-ok"),
        pytest.param(
            ["deploy", "--target", "prod"], True, True, id="required-option-present"
        ),
        # A runnable transcript's value-taking option greedily takes the very
        # next token, exactly like Click — even one shaped like another
        # option; a mention still catches the apparent typo.
        pytest.param(
            ["rules", "--pattern", "--bogus"],
            True,
            True,
            id="option-value-greedy-runnable-ok",
        ),
        pytest.param(
            ["rules", "--pattern", "--bogus"],
            False,
            False,
            id="option-value-not-greedy-inline-violation",
        ),
        # A required variadic still needs at least one value.
        pytest.param(["files"], True, False, id="required-variadic-empty-violation"),
        pytest.param(["files"], False, True, id="required-variadic-inline-ok"),
        pytest.param(
            ["files", "a.csv"], True, True, id="required-variadic-one-value-ok"
        ),
    ],
)
def test_resolve_invocation_runnable_scoping(
    _fixture_cli: TyperGroup,
    tokens: list[str],
    runnable: bool,
    expected_ok: bool,
) -> None:
    """A fenced shell block is strict; an inline mention or table row is not."""
    problem = _resolve_invocation(tokens, _fixture_cli, runnable=runnable)
    assert (problem is None) == expected_ok, problem


def test_invocations_redirection_terminates() -> None:
    """`2>&1 | tee log` ends the invocation right after the command."""
    (command,) = _invocations("moneybin db show 2>&1 | tee log")
    assert command == ["db", "show"]


def test_invocations_semicolon_chain_finds_both() -> None:
    """A `;`-chained pair yields two separate, independently checkable commands."""
    commands = _invocations("moneybin db show; moneybin create x")
    assert commands == [["db", "show"], ["create", "x"]]


def test_resolve_invocation_elision_short_circuits(_fixture_cli: TyperGroup) -> None:
    """An elision (`...`) stops the check before a trailing bogus flag."""
    (command,) = _invocations("moneybin commit ... --bogus")
    assert command == ["commit", "...", "--bogus"]
    assert _resolve_invocation(command, _fixture_cli, runnable=True) is None


def test_invocations_unwraps_moneybin_substitution() -> None:
    """`$(moneybin …)` is unwrapped so the inner invocation is checked."""
    (command,) = _invocations("KEY=$(moneybin db show)")
    assert command == ["db", "show"]


def test_invocations_masks_non_moneybin_substitution() -> None:
    """`$(date …)` stays an opaque token — it never splits the outer command."""
    (command,) = _invocations("moneybin db show -o backup-$(date +%F).db")
    assert command == ["db", "show", "-o", "backup-SUBST.db"]


def test_invocations_elides_unterminated_quote_value(_fixture_cli: TyperGroup) -> None:
    """An unterminated quote (a multi-line string) elides rather than vanishing.

    Cutting the value away entirely would leave `--pattern` as the last token
    with nothing following it, which reads as a truncated invocation.
    """
    (command,) = _invocations('moneybin rules --pattern "SELECT * FROM')
    assert command == ["rules", "--pattern", "..."]
    assert _resolve_invocation(command, _fixture_cli, runnable=True) is None


def test_resolve_invocation_placeholder_then_bogus_flag(
    _fixture_cli: TyperGroup,
) -> None:
    (command,) = _invocations("moneybin create <name> --bogus")
    assert _resolve_invocation(command, _fixture_cli, runnable=False) is not None


def test_resolve_invocation_bracketed_bogus_option(_fixture_cli: TyperGroup) -> None:
    (command,) = _invocations("moneybin create <name> [--bogus]")
    assert _resolve_invocation(command, _fixture_cli, runnable=False) is not None


def test_invocations_drop_click_usage_options_placeholder(
    _fixture_cli: TyperGroup,
) -> None:
    """Click's `[OPTIONS]` names no positional; `[--yes]` still keeps its option."""
    (command,) = _invocations("moneybin create [OPTIONS] NAME [AMOUNT]")
    assert command == ["create", "NAME", "<optional>"]
    assert _resolve_invocation(command, _fixture_cli, runnable=False) is None
    (flagged,) = _invocations("moneybin commit [--yes]")
    assert flagged == ["commit", "--yes"]


def test_resolve_invocation_root_dash_h_unregistered(_fixture_cli: TyperGroup) -> None:
    (command,) = _invocations("moneybin -h")
    assert _resolve_invocation(command, _fixture_cli, runnable=True) is not None


def test_code_lines_reads_soft_wrapped_span(_fixture_cli: TyperGroup) -> None:
    """A code span that soft-wraps across a line is still read as one span."""
    text = "run `moneybin\ncommit --bogus` now"
    (entry,) = _code_lines(text)
    assert not entry.runnable
    (command,) = _invocations(entry.code)
    assert (
        _resolve_invocation(command, _fixture_cli, runnable=entry.runnable) is not None
    )


def test_full_pipeline_scopes_fenced_block_vs_inline_mention(
    _fixture_cli: TyperGroup,
) -> None:
    """End to end: the same bare-group text is strict fenced, lenient inline."""
    text = (
        "The `db` group manages the database; bare `moneybin db` is shown here "
        "only as a name, not something to run.\n"
        "\n"
        "```bash\n"
        "moneybin db\n"
        "```\n"
    )
    entries = _join_continuations(_code_lines(text))
    inline_problems = [
        _resolve_invocation(tokens, _fixture_cli, runnable=False)
        for entry in entries
        if not entry.runnable
        for tokens in _invocations(entry.code)
    ]
    fenced_problems = [
        _resolve_invocation(tokens, _fixture_cli, runnable=True)
        for entry in entries
        if entry.runnable
        for tokens in _invocations(entry.code)
    ]
    assert inline_problems == [None]
    assert fenced_problems and all(problem is not None for problem in fenced_problems)


# ---------------------------------------------------------------------------
# Generated reference pages match the code they are rendered from
# ---------------------------------------------------------------------------


def test_generated_references_are_current() -> None:
    """`docs/reference/cli/`, `mcp-tools.md`, and `configuration.md` are current.

    scripts/generate_reference_docs.py renders them from the command tree,
    the MCP server's tool list, and the settings model; a change to any of those
    that leaves the pages stale fails here. Run `make generate-docs` and
    commit the result.
    """
    from scripts.generate_reference_docs import stale_pages

    stale = stale_pages()
    assert not stale, (
        "Generated reference pages are stale; run `make generate-docs` and "
        "commit the result:\n" + "\n".join(str(page) for page in stale)
    )


# ---------------------------------------------------------------------------
# Refresh-cascade spellings in public docs match the runtime order
# ---------------------------------------------------------------------------


def test_public_docs_refresh_cascades_match_runtime() -> None:
    """Every `a → b → c` chain of refresh steps in a user-facing doc is canonical.

    A chain must list steps in the runtime's order; one that starts at the
    first step, or spans four or more, must run to the last step. A chain of a
    few middle steps stays free to describe a partial run. The derived literals
    in test_mcp_surface_docs.py pin the pipeline guide's own summary; this scans
    every other spelling, so a step appended to the cascade cannot leave a guide
    stale and green.
    """
    from moneybin.orchestration.refresh import CANONICAL_STEPS

    step = "|".join(CANONICAL_STEPS)
    chain = re.compile(rf"\b(?:{step})(?: → (?:{step}))+\b")
    violations: list[str] = []
    for document in _user_facing_documents():
        for number, line in enumerate(document.read_text().splitlines(), start=1):
            for found in chain.findall(line):
                names = found.split(" → ")
                order = [CANONICAL_STEPS.index(name) for name in names]
                in_order = order == sorted(set(order))
                must_finish = names[0] == CANONICAL_STEPS[0] or len(names) >= 4
                finished = names[-1] == CANONICAL_STEPS[-1]
                if not in_order or (must_finish and not finished):
                    relative = document.relative_to(_REPO_ROOT)
                    violations.append(f"{relative}:{number}: `{found}`")
    assert not violations, (
        "Public docs spell a refresh cascade that does not match "
        f"`{' → '.join(CANONICAL_STEPS)}`:\n" + "\n".join(violations)
    )


# ---------------------------------------------------------------------------
# Figures stated in public prose match the code at every site
# ---------------------------------------------------------------------------

_UNIT_WORDS: tuple[str, ...] = tuple(
    (
        "zero one two three four five six seven eight nine ten eleven twelve "
        "thirteen fourteen fifteen sixteen seventeen eighteen nineteen"
    ).split()
)
_TENS_WORDS: tuple[str, ...] = tuple(
    "twenty thirty forty fifty sixty seventy eighty ninety".split()
)


def _either_case(words: tuple[str, ...]) -> str:
    return "|".join(f"[{word[0].upper()}{word[0]}]{word[1:]}" for word in words)


# Digits (comma-grouped or not), or words up to 999: "1,000", "eight",
# "forty-six", "one hundred twelve".
_NUMBER = (
    r"(\d{1,3}(?:,\d{3})+|\d+|"
    rf"(?:(?:{_either_case(_UNIT_WORDS[1:10])}|[Aa]) hundred(?: and)?(?: |-))?"
    rf"(?:(?:{_either_case(_TENS_WORDS)})(?:[- ](?:{_either_case(_UNIT_WORDS[1:10])}))?"
    rf"|(?:{_either_case(_UNIT_WORDS)}))"
    r")"
)


def _as_int(token: str) -> int:
    if token.replace(",", "").isdigit():
        return int(token.replace(",", ""))
    total = 0
    for word in re.split(r"[\s-]+", token.lower()):
        if word == "a":
            total += 1
        elif word == "hundred":
            total *= 100
        elif word == "and":
            continue
        elif word in _UNIT_WORDS:
            total += _UNIT_WORDS.index(word)
        else:
            total += 20 + 10 * _TENS_WORDS.index(word)
    return total


class _Figure(NamedTuple):
    """One code-derived count and the prose spellings that state it.

    Each pattern's capture groups are the stated numbers, in `expected` order;
    a pattern that captures only the first number checks only the first.
    """

    label: str
    patterns: tuple[str, ...]
    expected: tuple[int, ...]


def _spec_domain_table() -> dict[str, frozenset[str]]:
    """The `Domain | Tools` table in the MCP spec, domain name → tool names."""
    text = (_REPO_ROOT / "docs" / "specs" / "moneybin-mcp.md").read_text()
    section = text.split("## Standard registry", 1)[1].split("\n## ", 1)[0]
    rows: dict[str, frozenset[str]] = {}
    for line in section.splitlines():
        cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
        if len(cells) == 2 and cells[0] not in {"Domain", "---"}:
            rows[cells[0]] = frozenset(re.findall(r"`([a-z_]+)`", cells[1]))
    return rows


def _hidden_stub_counts() -> tuple[int, int]:
    """(all whole-command stubs, the ones that exit 1) from the one enumeration.

    test_capability_parity.py owns that list and explains why it is written by
    hand rather than grepped for `_not_implemented`; a second derivation here
    would be the two-code-paths drift that list exists to prevent.
    """
    from tests.moneybin.test_mcp.test_capability_parity import (
        UNIMPLEMENTED_CLI_PATHS,
        UNIMPLEMENTED_EXIT_ONE_CLI_PATHS,
    )

    exit_one = len(UNIMPLEMENTED_EXIT_ONE_CLI_PATHS)
    return len(UNIMPLEMENTED_CLI_PATHS) + exit_one, exit_one


def _doctor_investment_check_count() -> int:
    """Length of the `investment_checks` list `DoctorService.run_all` runs.

    The list is local to the method, so it is read from the source rather
    than by running the doctor against a database.
    """
    import ast
    import inspect
    import textwrap

    from moneybin.services.doctor_service import DoctorService

    tree = ast.parse(textwrap.dedent(inspect.getsource(DoctorService.run_all)))
    literals: list[ast.List] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign | ast.AugAssign):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(
                isinstance(t, ast.Name) and t.id == "investment_checks" for t in targets
            ):
                assert isinstance(node, ast.Assign), "investment_checks is extended"
                assert isinstance(node.value, ast.List), "investment_checks not a list"
                literals.append(node.value)
        if (
            isinstance(node, ast.Attribute)
            and isinstance(node.value, ast.Name)
            and node.value.id == "investment_checks"
        ):
            raise AssertionError(f"investment_checks.{node.attr} changes the count")
    assert len(literals) == 1, "DoctorService.run_all no longer lists investment_checks"
    (checks,) = literals
    assert not any(isinstance(e, ast.Starred) for e in checks.elts), (
        "investment_checks unpacks a sequence; count it another way"
    )
    return len(checks.elts)


def _duckdb_versions() -> tuple[tuple[int, ...], tuple[int, ...]]:
    """(the version `uv.lock` pins, the `pyproject.toml` floor) for DuckDB."""
    import tomllib

    lock = tomllib.loads((_REPO_ROOT / "uv.lock").read_text())
    pinned = [p["version"] for p in lock["package"] if p["name"] == "duckdb"]
    assert len(pinned) == 1, f"uv.lock pins duckdb {len(pinned)} times: {pinned}"
    project = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text())
    floors = [
        found.group(1)
        for dep in project["project"]["dependencies"]
        if (found := re.fullmatch(r"duckdb>=(\d+(?:\.\d+)*)", dep))
    ]
    assert len(floors) == 1, "pyproject.toml no longer floors duckdb as `duckdb>=X.Y.Z`"
    version = re.fullmatch(r"\d+(?:\.\d+)*", pinned[0])
    assert version, f"uv.lock's duckdb {pinned[0]!r} is not a plain release"
    return (
        tuple(int(part) for part in pinned[0].split(".")),
        tuple(int(part) for part in floors[0].split(".")),
    )


#: Specs that restate a guarded figure beside their own contract; they are
#: scanned with the user-facing docs.
_LIVE_SPECS = (
    "docs/specs/moneybin-mcp.md",
    "docs/specs/mcp-architecture.md",
    "docs/specs/moneybin-capabilities.md",
)


def _blank_fenced_blocks(text: str) -> str:
    """Replace every fenced code block's characters with spaces, length-preserving."""
    out = [
        " " * len(line) if inside else line
        for line, _marker, inside, _opening in _fence_state(text)
    ]
    return "\n".join(out) + ("\n" if text.endswith("\n") else "")


def _stated_figures() -> list[_Figure]:
    import csv

    from moneybin.cli.commands.mcp import (
        _SUPPORTED_CLIENTS,  # pyright: ignore[reportPrivateUsage]  # the tuple is the figure
    )
    from moneybin.config import DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS, MCPConfig
    from moneybin.exports.catalog import BUNDLE_TABLES
    from moneybin.mcp.surface import STANDARD_TOOL_NAMES
    from moneybin.privacy.sensitivity import Sensitivity
    from moneybin.reports.definitions import ALL_REPORTS

    domains = _spec_domain_table()
    assert frozenset().union(*domains.values()) == STANDARD_TOOL_NAMES, (
        "The MCP spec's domain table no longer lists exactly the standard registry"
    )
    prefixes = {name.split("_")[0] for name in STANDARD_TOOL_NAMES}
    # The spec restates both counts in the sentence above its own table, and
    # specs are outside the user-facing scan, so pin that sentence here.
    spec_text = (_REPO_ROOT / "docs" / "specs" / "moneybin-mcp.md").read_text()
    spec_sentence = re.search(
        r"The (\d+) user-facing domains below group (\d+) literal tool-name prefixes",
        spec_text.replace("\n", " "),
    )
    assert spec_sentence is not None, "moneybin-mcp.md lost its domain-count sentence"
    assert tuple(int(group) for group in spec_sentence.groups()) == (
        len(domains),
        len(prefixes),
    ), "moneybin-mcp.md's domain-count sentence disagrees with its own table"
    seeds = _REPO_ROOT / "src" / "moneybin" / "sqlmesh" / "models" / "seeds"
    with (seeds / "categories.csv").open(newline="") as handle:
        seed_rows = list(csv.DictReader(handle))
    seeded_categories = len(seed_rows)
    seeded_primaries = len({row["category"] for row in seed_rows})
    mcp_defaults = MCPConfig()
    duckdb_pinned, duckdb_floor = _duckdb_versions()
    stub_count, exit_one_stub_count = _hidden_stub_counts()
    n = _NUMBER
    return [
        _Figure(
            "MCP domain groups",
            (rf"\b{n} (?:user-facing )?domain groups\b",),
            (len(domains),),
        ),
        _Figure(
            "MCP tool-name prefixes",
            (
                rf"\b{n} (?:literal )?tool-name prefixes\b",
                rf"\b{n} prefixes compose {n} domain groups\b",
            ),
            (len(prefixes), len(domains)),
        ),
        _Figure(
            "export bundle tables",
            # `\[?` admits a link opener between the count and its noun.
            (rf"\b{n}-table \[?(?:canonical |portability )?(?:bundle|catalog)s?\b",),
            (len(BUNDLE_TABLES),),
        ),
        _Figure(
            "registry tools beyond the four the getting-started guide names",
            (rf"\b{n} other tools\b",),
            (len(STANDARD_TOOL_NAMES) - 4,),
        ),
        _Figure(
            "MCP install clients",
            # Install-support wording is required so a count of some other
            # kind of client ("two clients can read concurrently") is not
            # compared with the install list.
            (
                rf"\b{n} (?:supported )?clients "
                r"(?:supported|MoneyBin is tested against|we test against)\b",
                rf"\b(?:Supported in|install across|any of the) {n} "
                r"(?:supported )?clients\b",
            ),
            (len(_SUPPORTED_CLIENTS),),
        ),
        _Figure(
            "MCP install clients beyond the Claude Desktop guide",
            (rf"\bother {n} clients\b",),
            (len(_SUPPORTED_CLIENTS) - 1,),
        ),
        _Figure(
            "hidden stub commands",
            (rf"\b{n} commands are stubs\b",),
            (stub_count,),
        ),
        _Figure(
            "hidden stubs that exit 0",
            (
                rf"\bthe first {n} exit `0`",
                rf"\b{n} reserved Typer paths that are still explicit "
                r"`_not_implemented` stubs",
            ),
            (stub_count - exit_one_stub_count,),
        ),
        _Figure(
            "hidden stubs under `db key`",
            (rf"\b{n} `db key` names\b",),
            (exit_one_stub_count,),
        ),
        _Figure(
            "seeded categories",
            (rf"\b{n} seeded categories\b",),
            (seeded_categories,),
        ),
        _Figure(
            # "~95 subcategories" is worded as a bound, so only the primary
            # count is captured and pinned.
            "seeded primary categories",
            (rf"\b{n} primary(?: categories)?(?:,| with) ~\d+ subcategories\b",),
            (seeded_primaries,),
        ),
        _Figure(
            "built-in reports",
            (rf"\b{n} built-in reports\b",),
            # ALL_REPORTS is what the CLI and the report catalog register.
            (len(ALL_REPORTS),),
        ),
        _Figure(
            "system doctor investment checks",
            # The roadmap's "gains nine investment checks" dates M1G.4, before
            # the four price checks of M1J.3 C.2; it is history, not the count.
            (rf"(?<!gains\s)\b{n} investment checks\b",),
            (_doctor_investment_check_count(),),
        ),
        _Figure(
            "sensitivity tiers",
            (rf"\b{n} sensitivity tiers\b",),
            (len(Sensitivity),),
        ),
        _Figure(
            "write-lock wait budget, in seconds",
            (
                rf"write-lock wait budget (?:elapses|expires) \({n} s\b",
                rf"\b{n} s write-lock budget\b",
                rf"\(default {n} s, `DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS`",
            ),
            (int(DEFAULT_WRITE_LOCK_MAX_WAIT_SECONDS),),
        ),
        _Figure(
            "MCP tool timeout, in seconds",
            (
                rf"\b{n}-second default dispatch cap\b",
                rf"\b{n}s dispatch cap\b",
                rf"timeout guard \({n}s default\b",
                rf"`mcp\.tool_timeout_seconds` \(default \**{n} s\b",
                rf"\brows with a {n}-second limit\b",
            ),
            (int(mcp_defaults.tool_timeout_seconds),),
        ),
        _Figure(
            "MCP row cap",
            (
                rf"`MONEYBIN_MCP__MAX_ROWS`, {n} by default\b",
                rf"`mcp\.max_rows` from `MoneyBinSettings` \(default \**{n}\b",
                rf"\bcaps results at {n} rows\b",
            ),
            (mcp_defaults.max_rows,),
        ),
        _Figure(
            "bundled DuckDB version",
            (r"\bbundles \**DuckDB (\d+)\.(\d+)\.(\d+)\b",),
            duckdb_pinned,
        ),
        _Figure(
            "DuckDB version floor",
            (r"`duckdb>=(\d+)\.(\d+)\.(\d+)`",),
            duckdb_floor,
        ),
    ]


def test_public_docs_stated_figures_match_code() -> None:
    """Every statement of a figure in `_stated_figures` equals the derived value.

    Any user-facing doc or live MCP spec may state a listed figure; each
    statement must equal the value the code derives, in every spelling the
    patterns recognise, across hard wraps, and each figure must be stated at
    least once so a deleted sentence cannot leave a dead entry here. Numbers
    inside transcripts are dated evidence and are not scanned; a figure with
    no cheap derivation is written as a bound ("more than thirty") rather than
    pinned here. The table is the guard's scope, not a claim about every
    number in the docs: the `raw`/`prep` CRITICAL declaration counts and the
    registry's tool count are pinned the same way by
    tests/moneybin/test_docs/test_internal_critical_docs.py and
    test_mcp_surface_docs.py, which also cover the CHANGELOG and shipped
    source strings; a count absent from all three is unguarded until someone
    adds it.
    """
    documents = [
        *_user_facing_documents(),
        *(_REPO_ROOT / spec for spec in _LIVE_SPECS),
    ]
    violations: list[str] = []
    for figure in _stated_figures():
        stated_anywhere = False
        for document in documents:
            relative = document.relative_to(_REPO_ROOT).as_posix()
            text = document.read_text()
            # Blanking fences and turning newlines into spaces both keep every
            # offset, so a phrase split across a hard wrap still matches, a
            # transcript's numbers are never read, and line numbers stay right.
            flat = _blank_fenced_blocks(text).replace("\n", " ")
            for pattern in figure.patterns:
                for found in re.finditer(pattern.replace(" ", r"\s+"), flat):
                    stated_anywhere = True
                    stated = tuple(_as_int(group) for group in found.groups() if group)
                    if stated != figure.expected[: len(stated)]:
                        number = text.count("\n", 0, found.start()) + 1
                        violations.append(
                            f"{relative}:{number}: `{found.group(0)}` states "
                            f"{stated}; the code derives {figure.expected}"
                        )
        if not stated_anywhere:
            violations.append(f"no public doc states the {figure.label} any more")
    assert not violations, "Public docs state a figure the code contradicts:\n" + (
        "\n".join(violations)
    )


def test_cli_spec_profile_config_example_matches_generator(tmp_path: Path) -> None:
    """The spec's profile config.yaml example has the keys `profile create` writes.

    The example once showed a `sync:` block and `max_file_size_mb` that the
    generator never wrote; comparing section and key sets keeps it honest.
    """
    import yaml

    from moneybin.utils.user_config import generate_profile_config

    spec = (_REPO_ROOT / "docs/specs/moneybin-cli.md").read_text()
    section = spec.split("### Profile config (", 1)[1]
    found = re.search(r"```yaml\n(.*?)```", section, re.DOTALL)
    assert found, "moneybin-cli.md's Profile config section has no yaml example"
    documented = yaml.safe_load(found.group(1))

    written = yaml.safe_load(
        generate_profile_config(tmp_path / "example", "example").read_text()
    )

    def shape(config: dict[str, dict[str, object]]) -> dict[str, set[str]]:
        return {name: set(keys) for name, keys in config.items()}

    assert shape(documented) == shape(written)


def test_blank_fenced_blocks_hides_top_level_and_indented_fences() -> None:
    """Fence content is blanked, markers and every offset survive, prose stays."""
    text = (
        "intro eight clients\n"
        "```bash\n"
        "65 invariants checked\n"
        "```\n"
        "- item\n"
        "  ```json\n"
        '  {"clients": "eight clients"}\n'
        "  ```\n"
        "after 13-table canonical bundle\n"
    )
    blanked = _blank_fenced_blocks(text)
    assert len(blanked) == len(text)
    assert blanked.count("\n") == text.count("\n")
    assert "65 invariants" not in blanked
    assert '"eight clients"' not in blanked
    assert blanked.startswith("intro eight clients\n```bash\n")
    assert "  ```json\n" in blanked and "  ```\n" in blanked
    assert blanked.endswith("after 13-table canonical bundle\n")
    assert _blank_fenced_blocks("no trailing newline") == "no trailing newline"


def test_public_docs_list_exactly_the_supported_clients() -> None:
    """Every complete `--client` enumeration is the code's tuple, name for name.

    The count figure above cannot see one client swapped for another; the
    per-client install sections would go stale with the count still right.
    The MCP clients guide carries the list as bullets and the CLI reference
    as a sentence; the CLI spec carries it twice, in its command tree and in
    the `mcp install` section. All four are checked.
    """
    from moneybin.cli.commands.mcp import (
        _SUPPORTED_CLIENTS,  # pyright: ignore[reportPrivateUsage]  # the tuple is the figure
    )

    guide = (_REPO_ROOT / "docs" / "guides" / "mcp-clients.md").read_text()
    lead = "The supported `--client` values are:"
    assert lead in guide, "mcp-clients.md lost its --client list"
    listing = guide.split(lead, 1)[1].split("\n\n", 2)[1]
    reference = (_REPO_ROOT / "docs" / "guides" / "cli-reference.md").read_text()
    sentence = re.search(
        r"the supported clients are (.*?), and ([a-z-]+),", reference.replace("\n", " ")
    )
    assert sentence is not None, "cli-reference.md lost its supported-clients sentence"
    cli_spec = (_REPO_ROOT / "docs" / "specs" / "moneybin-cli.md").read_text()
    tree = re.search(r"\[--client ([a-z|-]+)\]", cli_spec)
    assert tree is not None, "moneybin-cli.md lost its --client command-tree entry"
    spec_sentence = re.search(r"^Supported clients: (.*?)\.", cli_spec, re.MULTILINE)
    assert spec_sentence is not None, "moneybin-cli.md lost its supported-clients line"
    enumerations = {
        "docs/guides/mcp-clients.md": set(
            re.findall(r"^- `([a-z-]+)`", listing, flags=re.MULTILINE)
        ),
        "docs/guides/cli-reference.md": {
            *sentence.group(1).split(", "),
            sentence.group(2),
        },
        "docs/specs/moneybin-cli.md (command tree)": set(tree.group(1).split("|")),
        "docs/specs/moneybin-cli.md (mcp install)": set(
            re.findall(r"`([a-z-]+)`", spec_sentence.group(1))
        ),
    }
    for relative, listed in enumerations.items():
        assert listed == set(_SUPPORTED_CLIENTS), (
            f"{relative}: missing={sorted(set(_SUPPORTED_CLIENTS) - listed)!r}; "
            f"extra={sorted(listed - set(_SUPPORTED_CLIENTS))!r}"
        )
    # The per-client sections use display names, which no code owns, so they
    # are pinned by count: one section per supported client.
    setup_heading = "\n## Per-client setup\n"
    assert setup_heading in guide, "mcp-clients.md lost its Per-client setup section"
    setup = guide.split(setup_heading, 1)[1].split("\n## ", 1)[0]
    headings = re.findall(r"^### (.+)$", setup, flags=re.MULTILINE)
    assert len(headings) == len(_SUPPORTED_CLIENTS), (
        f"Per-client setup has {len(headings)} subsections for "
        f"{len(_SUPPORTED_CLIENTS)} clients; each subsection there is one "
        f"client: {headings}"
    )


def test_getting_started_names_live_registry_tools() -> None:
    """The four tools the guide names are distinct registry members.

    The "46 other tools" figure is the registry size minus four; a renamed or
    retired tool would keep that subtraction right while the sentence named a
    tool that no longer exists.
    """
    from moneybin.mcp.surface import STANDARD_TOOL_NAMES

    text = (_REPO_ROOT / "docs" / "guides" / "getting-started.md").read_text()
    sentence = re.search(r"reads — (.*?) other tools —", text.replace("\n", " "))
    assert sentence is not None, "getting-started.md lost its named-tools sentence"
    named = re.findall(r"`([a-z_]+)`", sentence.group(1))
    assert len(named) == 4 and len(set(named)) == 4, named
    assert set(named) <= STANDARD_TOOL_NAMES, sorted(set(named) - STANDARD_TOOL_NAMES)


def test_cli_reference_enumerates_exactly_the_hidden_stubs() -> None:
    """The stub sentence names every hidden stub path and nothing else.

    The count figures above cannot see one stub implemented and another added;
    the sentence would keep its totals while naming the wrong commands.
    """
    from tests.moneybin.test_mcp.test_capability_parity import (
        UNIMPLEMENTED_CLI_PATHS,
        UNIMPLEMENTED_EXIT_ONE_CLI_PATHS,
    )

    text = (_REPO_ROOT / "docs" / "guides" / "cli-reference.md").read_text()
    sentence = re.search(
        r"hidden from `--help`\*\*, so the CLI never advertises what it cannot do: "
        r"(.*?)\. Each stays invocable",
        text.replace("\n", " "),
    )
    assert sentence is not None, "cli-reference.md lost its stub enumeration"
    # Each comma-separated item is `a b c`/`d`/`e`: the first name is a full
    # path and every slash-joined name after it replaces that path's last word.
    listed: set[str] = set()
    for item in re.split(r", (?:and )?", sentence.group(1)):
        names = re.findall(r"`([^`]+)`", item)
        prefix = names[0].rsplit(" ", 1)[0]
        listed.add(names[0])
        listed.update(f"{prefix} {name}" for name in names[1:])
    expected = UNIMPLEMENTED_CLI_PATHS | UNIMPLEMENTED_EXIT_ONE_CLI_PATHS
    assert listed == expected, (
        f"missing={sorted(expected - listed)!r}; extra={sorted(listed - expected)!r}"
    )
    assert all(path.startswith("db key ") for path in UNIMPLEMENTED_EXIT_ONE_CLI_PATHS)
    assert not any(path.startswith("db key ") for path in UNIMPLEMENTED_CLI_PATHS), (
        "the sentence's `db key` exit-1 attribution no longer holds"
    )


def test_number_parser_reads_compound_word_forms() -> None:
    """Word-form numbers above twenty parse whole, not by their last word."""
    cases = {
        "eight": 8,
        "Twenty": 20,
        "forty-six": 46,
        "forty six": 46,
        "one hundred twelve": 112,
        "a hundred and twelve": 112,
        "112": 112,
    }
    for spelled, value in cases.items():
        found = re.fullmatch(_NUMBER, spelled)
        assert found is not None, spelled
        assert _as_int(found.group(1)) == value, spelled
