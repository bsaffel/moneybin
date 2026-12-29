-- Earlier pulls did not record these fields. Leave existing values NULL.

ALTER TABLE raw.plaid_accounts ADD COLUMN IF NOT EXISTS apy DECIMAL(18, 8);
ALTER TABLE raw.plaid_accounts ADD COLUMN IF NOT EXISTS holder_category VARCHAR;

ALTER TABLE raw.plaid_transactions ADD COLUMN IF NOT EXISTS transaction_datetime TIMESTAMPTZ;
ALTER TABLE raw.plaid_transactions ADD COLUMN IF NOT EXISTS unofficial_currency_code VARCHAR;
ALTER TABLE raw.plaid_transactions ADD COLUMN IF NOT EXISTS authorized_datetime TIMESTAMPTZ;
ALTER TABLE raw.plaid_transactions ADD COLUMN IF NOT EXISTS merchant_category_code VARCHAR;
ALTER TABLE raw.plaid_transactions ADD COLUMN IF NOT EXISTS location_store_number VARCHAR;

ALTER TABLE raw.plaid_securities ADD COLUMN IF NOT EXISTS security_subtype VARCHAR;
ALTER TABLE raw.plaid_securities ADD COLUMN IF NOT EXISTS update_datetime TIMESTAMPTZ;
ALTER TABLE raw.plaid_securities ADD COLUMN IF NOT EXISTS figi VARCHAR;
ALTER TABLE raw.plaid_securities ADD COLUMN IF NOT EXISTS proxy_security_id VARCHAR;

ALTER TABLE raw.plaid_investment_holdings ADD COLUMN IF NOT EXISTS institution_price_datetime TIMESTAMPTZ;
