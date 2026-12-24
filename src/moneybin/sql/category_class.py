"""Accounting class derived from a ``category_id`` prefix.

``moneybin.seeds.refresh_views`` uses it for a ``seeds.categories`` that has no
``class`` column yet.
"""

from __future__ import annotations

CATEGORY_CLASS_FROM_ID_CASE_SQL = """CASE
    WHEN category_id LIKE 'INC%' THEN 'income'
    WHEN category_id LIKE 'TRN%' THEN 'transfer'
    WHEN category_id LIKE 'LNP%' THEN 'debt'
    ELSE 'expense'
END"""
