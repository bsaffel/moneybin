"""Commands and AI tools name and describe a shared filter in one place."""

from __future__ import annotations

from typing import Any

from pydantic import TypeAdapter

from moneybin.cli.filters import limit_option, parse_time_range
from moneybin.mcp import filters as tool_filters
from moneybin.protocol import filters
from moneybin.protocol.filters import SharedFilter
from tests.moneybin.test_mcp.test_account_selectors import cli_params, mcp_schemas

SHARED = [v for v in vars(filters).values() if isinstance(v, SharedFilter)]
BY_OPTION = {shared.option: shared for shared in SHARED}

# The flag is the same word for something that is not a filter.
NOT_FILTERS = {
    ("db restore", "--from"): "a backup file",
    ("export bundle", "--to"): "a destination",
    ("export report", "--to"): "a destination",
    ("gsheet connect", "--account"): "assigns the sheet's rows",
    ("import confirm", "--account"): "assigns the file's rows",
    ("import files", "--account"): "assigns the file's rows",
}
# Logs and stats take windows such as 7d; a report declares its own parameters.
OWN_DATES = ("logs", "stats", "reports")
OTHER_OPTIONS = {
    *("--since", "--until", "--start", "--end", "--start-date", "--end-date"),
    *("--from-date", "--to-date", "--date-from", "--date-to", "--date-range"),
    *("--amount-min", "--amount-max", "--min", "--max"),
    *("--last", "--top", "--max-rows", "--count"),
    *("--include-closed", "--archived", "--all-accounts"),
}
OTHER_PARAMETERS = {
    option.removeprefix("--").replace("-", "_") for option in OTHER_OPTIONS
} - {"start", "end"} | {"from", "to", "max_results", "page_size"}

# Each shared parameter's schema, apart from the default and a smaller maximum.
TOOL_FILTERS: dict[str, Any] = {
    "account": tool_filters.AccountFilter,
    "accounts": tool_filters.AccountsFilter,
    "security": tool_filters.SecurityFilter,
    "start": tool_filters.StartFilter,
    "end": tool_filters.EndFilter,
    "min_amount": tool_filters.MinAmountFilter,
    "max_amount": tool_filters.MaxAmountFilter,
    "limit": tool_filters.LimitFilter,
    "include_archived": tool_filters.IncludeArchivedFilter,
}
# Writes, where the account is the one to change or to file rows under.
TOOLS_THAT_CHANGE_AN_ACCOUNT = {
    "accounts_balance_assert",
    "accounts_links_run",
    "accounts_set",
    "gsheet_connect",
    "import_confirm",
}


def test_every_terminal_filter_is_the_shared_one() -> None:
    # A built-in report's command takes the parameters its definition declares.
    declared = {path for path, _ in cli_params() if path.startswith("reports ")} - {
        "reports list",
        "reports run",
    }
    checked: set[str] = set()
    wrong: list[tuple[str, str]] = []
    for path, param in cli_params():
        for option in set(param.opts) & set(BY_OPTION):
            if (path, option) in NOT_FILTERS or path in declared:
                continue
            checked.add(option)
            if not (param.help or "").startswith(BY_OPTION[option].help):
                wrong.append((path, option))
            if option == filters.LIMIT.option and (
                "-n" not in param.opts or param.min is None
            ):
                wrong.append((path, option))
    assert wrong == []
    assert checked == set(BY_OPTION)


def test_no_command_gives_a_shared_filter_another_name() -> None:
    wrong = [
        (path, option)
        for path, param in cli_params()
        for option in param.opts
        if option in OTHER_OPTIONS and path.split()[0] not in OWN_DATES
    ]
    assert wrong == []


def test_every_tool_filter_is_the_shared_one() -> None:
    def shape(schema: dict[str, Any]) -> dict[str, Any]:
        return {
            key: value
            for key, value in schema.items()
            if key not in {"default", "title", "maximum"}
        }

    expected = {
        name: TypeAdapter(annotation).json_schema()
        for name, annotation in TOOL_FILTERS.items()
    }
    checked: set[str] = set()
    wrong: list[tuple[str, str]] = []
    for tool, schema in mcp_schemas().items():
        for name, parameter in schema.get("properties", {}).items():
            if name not in expected or (
                name == "account" and tool in TOOLS_THAT_CHANGE_AN_ACCOUNT
            ):
                continue
            checked.add(name)
            want = expected[name]
            # An optional limit, whose default comes from a setting, is a union.
            if name == "limit" and "anyOf" in parameter:
                parameter = parameter["anyOf"][0]
            if shape(parameter) != shape(want):
                wrong.append((tool, name))
    assert wrong == []
    assert checked == set(TOOL_FILTERS)


def test_no_tool_gives_a_shared_filter_another_name() -> None:
    wrong = [
        (tool, name)
        for tool, schema in mcp_schemas().items()
        for name in schema.get("properties", {})
        if name in OTHER_PARAMETERS
    ]
    assert wrong == []


def test_both_surfaces_share_one_meaning() -> None:
    """The tool text comes from the same constant as the terminal help."""
    for shared in SHARED:
        if shared is filters.LIMIT:  # described by its name and minimum
            continue
        schema = TypeAdapter(TOOL_FILTERS[shared.parameter]).json_schema()
        assert schema["description"] == shared.help
    assert limit_option(5).help == filters.LIMIT.help


def test_a_bare_end_date_covers_its_whole_day() -> None:
    assert parse_time_range("2026-01-31", "2026-01-31") == (
        "2026-01-31T00:00:00",
        "2026-01-31T23:59:59.999999",
    )
    assert parse_time_range(None, "2026-01-31T08:00:00") == (
        None,
        "2026-01-31T08:00:00",
    )
