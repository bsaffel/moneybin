"""Regression guards for CLI cold-start cost.

Every E2E subprocess and every shell autocomplete pays the full module-import
cost for ``moneybin.cli.main``. Eager imports of heavy dependencies (fastmcp,
sqlmesh, polars) at any point reachable from ``moneybin.cli.main``'s
module-top would defeat the lazy-load and deferred-import patterns these
tests guard. See `.claude/rules/cli.md` → "Cold-Start Hygiene".
"""

from __future__ import annotations

import pkgutil
import subprocess  # noqa: S404  # clean-interpreter import check
import sys

import pytest

import moneybin.cli.commands

# Modules that must NOT load when `moneybin.cli.main` is merely imported.
# Substring match — covers parent packages and any fastmcp.* / sqlmesh.* /
# polars.* submodule.
_HEAVY_PREFIXES: tuple[str, ...] = ("fastmcp", "sqlmesh", "polars")


def test_cli_main_import_does_not_load_heavy_deps() -> None:
    """Importing ``moneybin.cli.main`` must not pull fastmcp, sqlmesh, or polars.

    Runs in a clean subprocess so test ordering can't leak modules from
    earlier tests. If this fails, some module on the import chain from
    ``moneybin.cli.main`` is doing an eager ``from <heavy> import …`` at
    its module top — move the import inside the function that needs it
    (see ``src/moneybin/cli/commands/mcp.py`` for the pattern).
    """
    prefixes_repr = repr(list(_HEAVY_PREFIXES))
    snippet = (
        "import sys\n"
        "import moneybin.cli.main  # noqa: F401\n"
        f"prefixes = {prefixes_repr}\n"
        "loaded = sorted(\n"
        "    m for m in sys.modules\n"
        "    if any(m == p or m.startswith(p + '.') for p in prefixes)\n"
        ")\n"
        "print('LOADED:' + ','.join(loaded))\n"
    )
    result = subprocess.run(  # noqa: S603  # controlled snippet, not user input
        [sys.executable, "-c", snippet],
        capture_output=True,
        text=True,
        check=True,
    )
    loaded = result.stdout.strip().removeprefix("LOADED:")
    assert not loaded, (
        "moneybin.cli.main triggered eager import of heavy modules: "
        f"{loaded}. Defer the import inside the command function body."
    )


_COMMAND_MODULES = [
    module.name
    for module in pkgutil.iter_modules(
        moneybin.cli.commands.__path__, "moneybin.cli.commands."
    )
]


@pytest.mark.parametrize(
    ("modules", "heavy"),
    [
        pytest.param(_COMMAND_MODULES, ("sqlmesh",), id="every-command-group"),
        pytest.param(
            [
                "moneybin.investments.opening_sql",
                "moneybin.investments.dependency_publication",
                "moneybin.services.investment_membership_service",
            ],
            ("sqlmesh",),
            id="investments",
        ),
        pytest.param(
            [
                "moneybin.services.undo_dispatch",
                "moneybin.services.undo_service",
                "moneybin.cli.commands.accounts",
                "moneybin.cli.commands.system",
            ],
            ("sqlmesh", "openpyxl", "pyarrow"),
            id="undo",
        ),
        pytest.param(
            ["moneybin.connectors.rates", "moneybin.services.currency_service"],
            ("sqlmesh", "polars", "httpx"),
            id="currency",
        ),
    ],
)
def test_module_import_does_not_load_heavy_deps(
    modules: list[str], heavy: tuple[str, ...]
) -> None:
    """These modules load their heavy libraries inside the functions that use them."""
    snippet = (
        "import importlib, sys\n"
        f"for name in {modules!r}:\n"
        "    importlib.import_module(name)\n"
        f"print('LOADED:' + ','.join(m for m in {heavy!r} if m in sys.modules))\n"
    )
    result = subprocess.run(  # noqa: S603  # controlled snippet, not user input
        [sys.executable, "-c", snippet],
        capture_output=True,
        text=True,
        check=True,
    )
    loaded = result.stdout.strip().removeprefix("LOADED:")
    assert not loaded, f"importing {modules} loaded {loaded}"


def test_account_links_service_does_not_eagerly_load_import_service() -> None:
    """``AccountLinksService`` must not be a second eager path onto that graph.

    ``import_service`` sits on the CLI cold path today through
    ``import_inbox`` → ``inbox_service``, so a module-level import here costs
    nothing measurable *right now* — which is exactly why it would survive
    review and then quietly defeat the deferral of that other path.

    Scoped to this one module rather than to ``cli.main`` on purpose: a
    ``cli.main`` assertion would fail for the pre-existing ``inbox_service``
    path and so could never go green, which makes it a guard that proves
    nothing about this module.
    """
    snippet = (
        "import sys\n"
        "import moneybin.services.account_links_service  # noqa: F401\n"
        "print('LOADED:' + str('moneybin.services.import_service' in sys.modules))\n"
    )
    result = subprocess.run(  # noqa: S603  # controlled snippet, not user input
        [sys.executable, "-c", snippet],
        capture_output=True,
        text=True,
        check=True,
    )

    assert result.stdout.strip() == "LOADED:False", (
        "moneybin.services.account_links_service eagerly imported "
        "moneybin.services.import_service. Defer it into the method that "
        "needs it (see propose_pair)."
    )


def test_root_help_does_not_import_command_modules() -> None:
    """``moneybin --help`` lists every command without importing any of them.

    Command groups load lazily (``_MoneyBinRoot.lazy_commands``); an eager
    ``from .commands import x`` in ``cli/main.py`` would put every service graph
    back on the cold path, which no heavy-dependency check above would notice.
    """
    snippet = (
        "import sys\n"
        "from typer.testing import CliRunner\n"
        "from moneybin.cli.main import app\n"
        "assert CliRunner().invoke(app, ['--help']).exit_code == 0\n"
        "loaded = sorted(m for m in sys.modules\n"
        "    if m.startswith('moneybin.cli.commands.'))\n"
        "print('LOADED:' + ','.join(loaded))\n"
    )
    result = subprocess.run(  # noqa: S603  # controlled snippet, not user input
        [sys.executable, "-c", snippet],
        capture_output=True,
        text=True,
        check=True,
    )
    loaded = result.stdout.strip().removeprefix("LOADED:")
    assert not loaded, f"`moneybin --help` imported command modules: {loaded}."


def test_lazy_commands_match_help_sections() -> None:
    """Every lazy root command has a help entry; only hidden ones may lack one."""
    from moneybin.cli.main import _MoneyBinRoot  # pyright: ignore[reportPrivateUsage]  # the registry under test
    from moneybin.cli.navigation import HELP_SECTIONS

    documented = {name for commands in HELP_SECTIONS.values() for name in commands}
    lazy = _MoneyBinRoot.lazy_commands
    hidden = {name for name, spec in lazy.items() if spec.hidden}
    assert set(lazy) - hidden == documented
