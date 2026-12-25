"""MoneyBin promises no telemetry and no update checks; its libraries must agree.

SQLMesh reports usage to its maker and FastMCP asks PyPI for its latest version
unless each is told not to. Both read an environment variable once, at import,
so the only reliable place to set it is ``moneybin/__init__.py``.
"""

from __future__ import annotations

import os
import subprocess  # noqa: S404  # clean-interpreter import check
import sys

from sqlmesh.core.analytics.dispatcher import NoopEventDispatcher

from moneybin.sqlmesh.config import config as sqlmesh_project_config

_SNIPPET = """
import moneybin
import fastmcp
from sqlmesh.core import analytics
print(type(analytics.collector._dispatcher).__name__)
print(fastmcp.settings.check_for_updates)
"""


def test_importing_moneybin_silences_both_libraries() -> None:
    """Both are off even when the environment asks for the opposite."""
    env = os.environ | {
        "SQLMESH__DISABLE_ANONYMIZED_ANALYTICS": "false",
        "FASTMCP_CHECK_FOR_UPDATES": "stable",
    }
    result = subprocess.run(  # noqa: S603  # controlled snippet, not user input
        [sys.executable, "-c", _SNIPPET],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )

    dispatcher, update_check = result.stdout.split()
    assert dispatcher == NoopEventDispatcher.__name__
    assert update_check == "off"


def test_direct_sqlmesh_commands_send_nothing() -> None:
    """The ``sqlmesh`` command loads before MoneyBin, so its config opts out."""
    assert sqlmesh_project_config.disable_anonymized_analytics is True
