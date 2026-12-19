"""Safe derived labels never replace immutable original SimpleFIN account names."""

import pytest

from moneybin.database import Database
from tests.moneybin.test_extractors.test_simplefin_extractor import load, source
from tests.moneybin.test_stg_simplefin import bind_account, materialize


@pytest.mark.integration
@pytest.mark.slow
def test_simplefin_display_uses_existing_masker_without_changing_original_name(
    db: Database,
) -> None:
    name = "Checking 123456789"
    load(db, source(account_changes={"name": name}))
    bind_account(db)
    materialize(db)
    assert db.execute(
        "SELECT display_name FROM core.dim_accounts WHERE account_id='canonical'"
    ).fetchone() == ("Checking ****6789",)
    assert db.execute(
        "SELECT name, json_extract_string(original_record, '$.name') FROM raw.simplefin_accounts"
    ).fetchone() == (name, name)
