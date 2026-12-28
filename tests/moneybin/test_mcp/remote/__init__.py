"""Authenticated remote MCP contract and safety tests."""

from pathlib import Path

# Keep sockaddr_un short even when pytest's temporary tree exceeds its limit.
SOCKET_ROOT = Path("/tmp").resolve()  # noqa: S108  # parent of private TemporaryDirectory instances
