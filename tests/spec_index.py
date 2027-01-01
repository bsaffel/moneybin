"""Reads docs/specs/INDEX.md, which says which specs are frozen."""

from __future__ import annotations

import re
from pathlib import Path

SPECS = Path(__file__).parents[1] / "docs/specs"
_ROW = re.compile(
    r"^\|\s*\[[^\]]*\]\(([a-z0-9-]+\.md)\)\s*\|([^|]*)\|([^|]*)\|", re.MULTILINE
)
_FROZEN_TYPES = {"Feature", "Umbrella"}


def frozen_specs() -> set[Path]:
    """Shipped Feature and Umbrella specs: dated records, not current truth."""
    return {
        SPECS / name
        for name, spec_type, status in _ROW.findall((SPECS / "INDEX.md").read_text())
        if spec_type.strip() in _FROZEN_TYPES and status.strip() == "implemented"
    }
