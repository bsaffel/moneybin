"""Every prep model that projects an identifier-named column declares it CRITICAL.

An undeclared `prep` column is returned as stored, so an identifier has to be
declared. This walks projected column NAMES only, never values, so it holds
without a database and cannot pass by luck of what a fixture contains.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from sqlglot import exp

from moneybin.database import SQLMESH_ROOT
from moneybin.privacy.taxonomy import INTERNAL_CRITICAL, Tier
from tests.moneybin.sqlmesh_model_helpers import load_model

_PREP_DIR = SQLMESH_ROOT / "models" / "prep"

# Names that carry an account key, an account/routing number, or a whole source record.
_IDENTIFIER_NAME = re.compile(
    r"^(source_account_key|routing_number|account_number(_masked)?"
    r"|native_scope|original_record|original_payload)$"
)

_MODELS = sorted(_PREP_DIR.glob("*.sql"))


def _projected_names(path: Path) -> set[str]:
    """Every name any SELECT in the model projects, CTEs included (fail-closed)."""
    query = load_model(path).render_query_or_raise()
    return {
        name
        for select in query.find_all(exp.Select)
        for name in select.named_selects
        if name and name != "*"
    }


@pytest.mark.parametrize("path", _MODELS, ids=lambda p: p.stem)
def test_identifier_named_prep_columns_are_declared_critical(path: Path) -> None:
    names = {n for n in _projected_names(path) if _IDENTIFIER_NAME.match(n)}
    declared = INTERNAL_CRITICAL.get(("prep", path.stem), {})
    missing = sorted(names - declared.keys())
    assert not missing, (
        f"prep.{path.stem} projects {missing} but INTERNAL_CRITICAL does not "
        "declare them; add them in src/moneybin/privacy/taxonomy.py"
    )
    for column in names:
        assert declared[column].tier == Tier.CRITICAL
