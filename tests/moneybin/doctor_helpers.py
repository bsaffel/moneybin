"""Run one named query check from the doctor's lists."""

from __future__ import annotations

from moneybin.database import Database
from moneybin.services.doctor_checks import APP_ROW_CHECKS, INVESTMENT_ROW_CHECKS
from moneybin.services.doctor_service import DoctorService, InvariantResult


def run_row_check(db: Database, name: str) -> InvariantResult:
    """Run the row check called ``name``, as ``DoctorService`` would."""
    checks = {check.name: check for check in (*APP_ROW_CHECKS, *INVESTMENT_ROW_CHECKS)}
    return DoctorService(db)._run_row_check(checks[name])  # pyright: ignore[reportPrivateUsage]
